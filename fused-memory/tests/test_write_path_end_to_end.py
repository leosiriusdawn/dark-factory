"""Boundary row 20 of plans/review-all-s26-memory-service-write-path-and-graph-client-prd.md.

``add_memory`` runs end to end: the real SQLite durable queue, ``start()``, the
typed executor, the episode-identity reconciler under ``identity_lock``, the
write journal and the response. The journal rows the tests read are written by
the real queue worker, not seeded (INV-13), and the file reaches no private
name, which its own AST check proves.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from _ast_guard import parse_python_module

pytestmark = pytest.mark.medium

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
