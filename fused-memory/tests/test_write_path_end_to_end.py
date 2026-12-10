"""Boundary row 20 of plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md.

``add_memory`` runs end to end: the real SQLite durable queue, ``start()``, the
typed executor, the episode-identity reconciler under ``identity_lock``, the
write journal and the response. The journal rows the tests read are written by
the real queue worker, not seeded (INV-13), and the file reaches no private
name, which its own AST check proves.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

import pytest
from _ast_guard import parse_python_module

pytestmark = pytest.mark.medium

FUSED_MEMORY_DOTTED_PATH = re.compile(r'fused_memory(\.[A-Za-z_]\w*)+')


class PrivateNameHit(NamedTuple):
    lineno: int
    col_offset: int
    kind: str
    name: str


def is_private_name(name: str) -> bool:
    is_dunder = name.startswith('__') and name.endswith('__')
    return name.startswith('_') and not is_dunder


def is_private_fused_memory_path(path: str) -> bool:
    segments = path.split('.')
    return segments[0] == 'fused_memory' and any(map(is_private_name, segments))


def private_attribute_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    if isinstance(node, ast.Attribute) and is_private_name(node.attr):
        yield PrivateNameHit(node.lineno, node.col_offset, 'attribute', node.attr)


def private_import_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    """Private fused_memory module segments, and private names imported from any module.

    A tests/_*.py helper module's own underscore is its collision-avoidance
    convention (see _ast_guard's docstring), not privacy, so only fused_memory
    module paths are checked.
    """
    if isinstance(node, ast.Import):
        module_paths = [alias.name for alias in node.names]
        imported_names: list[str] = []
    elif isinstance(node, ast.ImportFrom):
        module_paths = [node.module or '']
        imported_names = [alias.name for alias in node.names]
    else:
        return
    for path in filter(is_private_fused_memory_path, module_paths):
        yield PrivateNameHit(node.lineno, node.col_offset, 'module path', path)
    for name in filter(is_private_name, imported_names):
        yield PrivateNameHit(node.lineno, node.col_offset, 'imported name', name)


def private_keyword_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    if isinstance(node, ast.keyword) and node.arg is not None and is_private_name(node.arg):
        yield PrivateNameHit(node.lineno, node.col_offset, 'keyword', node.arg)


def private_patch_target_hits(node: ast.AST) -> Iterator[PrivateNameHit]:
    if (
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and FUSED_MEMORY_DOTTED_PATH.fullmatch(node.value)
        and is_private_fused_memory_path(node.value)
    ):
        yield PrivateNameHit(node.lineno, node.col_offset, 'patch target', node.value)


PRIVATE_NAME_RULES = (
    private_attribute_hits,
    private_import_hits,
    private_keyword_hits,
    private_patch_target_hits,
)


def private_name_references(tree: ast.Module) -> list[str]:
    hits = sorted(
        hit
        for node in ast.walk(tree)
        for rule in PRIVATE_NAME_RULES
        for hit in rule(node)
    )
    return [f'line {hit.lineno}: {hit.kind} {hit.name}' for hit in hits]

SEEDED_PRIVATE_SHAPES = """\
svc._write_journal
from fused_memory.services.memory_service import _rrf_score
from fused_memory.backends._x import y
svc.add_memory(content='c', _source='x')
'fused_memory.services.memory_service._edge_provenance'
"""

PUBLIC_TWINS = """\
svc.write_journal
from fused_memory.services.memory_service import MemoryService
from _graph_access_fake import FakeGraphAccess
add_memory(content='c')
'fused_memory.services.memory_service.MemoryService'
"""


def test_the_check_flags_every_private_name_shape():
    assert private_name_references(ast.parse(SEEDED_PRIVATE_SHAPES)) == [
        'line 1: attribute _write_journal',
        'line 2: imported name _rrf_score',
        'line 3: module path fused_memory.backends._x',
        'line 4: keyword _source',
        'line 5: patch target fused_memory.services.memory_service._edge_provenance',
    ]
    assert private_name_references(ast.parse(PUBLIC_TWINS)) == []


def test_this_file_references_no_private_name():
    assert private_name_references(parse_python_module(Path(__file__))) == []
