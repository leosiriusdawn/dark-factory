"""Every direct vector write checks its width before the SET (task 6800, PRD C2 write chokepoints).

The static vecf32 scan sees only the SET clauses in fused-memory's own source.
graphiti_core-mediated vector writes (GraphitiBackend.add_episode, and
update_edge's fact ``edge.save``) are gated by
``GraphitiBackend._require_width(..., Access.WRITE)`` instead, and those gates are
pinned behaviourally in ``tests/test_backend_width_guard.py::TestGraphitiBackendGates``.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
from _graph_access_fake import FakeGraphAccess
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.embedder.width import ContainerFamily, EmbedderWidthMismatch

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]

FUSED_MEMORY_ROOT = Path(__file__).resolve().parent.parent
SCANNED_TREES = ('src', 'scripts')

# A literal Cypher assignment of a vecf32 value, e.g. ``SET n.name_embedding = vecf32($embedding)``.
_LITERAL_VECF32_ASSIGNMENT = re.compile(r'\b\w+\.\w+\s*=\s*vecf32\(')
# A rendered assignment: an f-string whose literal part ends in ``=`` and is followed by a
# placeholder that renders a vecf32 literal (``{format_vecf32_literal(...)}``).
_ASSIGNMENT_TAIL = re.compile(r'=\s*$')

ASSERTED_SITES = {
    ('src/fused_memory/backends/graphiti_client.py', 'GraphitiBackend.update_node_embedding'),
    ('src/fused_memory/maintenance/cross_graph_move.py', '_embedding_set_clause'),
    ('src/fused_memory/arm_harness/graph_copy.py', 'WRITE_NAME_EMBEDDINGS_CYPHER'),
    ('src/fused_memory/arm_harness/graph_copy.py', 'WRITE_FACT_EMBEDDINGS_CYPHER'),
    ('src/fused_memory/maintenance/reembed/graph_vectors.py', 'ENTITY_NAME'),
    ('src/fused_memory/maintenance/reembed/graph_vectors.py', 'RELATES_TO_FACT'),
}
REEMBED_PACKAGE = FUSED_MEMORY_ROOT / 'src/fused_memory/maintenance/reembed'

# Copy an existing in-graph vector, which cannot introduce a new width into a width-uniform graph.
EXEMPT_WIDTH_PRESERVING_COPIES = ('reassign_edge', 'redirect_node_edges')


def _renders_vecf32(node: ast.AST) -> bool:
    return any(
        isinstance(name, ast.Name) and 'vecf32' in name.id for name in ast.walk(node)
    )


def _is_vecf32_assignment(node: ast.AST) -> bool:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return bool(_LITERAL_VECF32_ASSIGNMENT.search(node.value))
    if isinstance(node, ast.JoinedStr):
        parts = node.values
        return any(
            isinstance(before, ast.Constant)
            and isinstance(before.value, str)
            and _ASSIGNMENT_TAIL.search(before.value)
            and isinstance(after, ast.FormattedValue)
            and _renders_vecf32(after.value)
            for before, after in zip(parts, parts[1:], strict=False)
        )
    return False


class _SiteCollector(ast.NodeVisitor):
    def __init__(self) -> None:
        self.scope: list[str] = []
        self.sites: set[str] = set()
        self.docstrings: set[int] = set()

    def _visit_scope(self, node: ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        body = node.body
        if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
            self.docstrings.add(id(body[0].value))
        self.scope.append(node.name)
        self.generic_visit(node)
        self.scope.pop()

    visit_ClassDef = _visit_scope
    visit_FunctionDef = _visit_scope
    visit_AsyncFunctionDef = _visit_scope

    def visit_Assign(self, node: ast.Assign) -> None:
        if not self.scope and _contains_assignment(node.value, self.docstrings):
            self.sites.update(t.id for t in node.targets if isinstance(t, ast.Name))
            return
        self.generic_visit(node)

    def visit_JoinedStr(self, node: ast.JoinedStr) -> None:
        if _is_vecf32_assignment(node):
            self._record()
            return
        self.generic_visit(node)

    def visit_Constant(self, node: ast.Constant) -> None:
        if id(node) not in self.docstrings and _is_vecf32_assignment(node):
            self._record()

    def _record(self) -> None:
        self.sites.add('.'.join(self.scope) if self.scope else '<module>')


def _contains_assignment(node: ast.AST, docstrings: set[int]) -> bool:
    return any(
        id(child) not in docstrings and _is_vecf32_assignment(child) for child in ast.walk(node)
    )


def enumerate_vecf32_write_sites() -> set[tuple[str, str]]:
    found: set[tuple[str, str]] = set()
    for tree in SCANNED_TREES:
        for path in sorted((FUSED_MEMORY_ROOT / tree).rglob('*.py')):
            collector = _SiteCollector()
            collector.visit(ast.parse(path.read_text(), filename=str(path)))
            relative = path.relative_to(FUSED_MEMORY_ROOT).as_posix()
            found.update((relative, site) for site in collector.sites)
    return found


@pytest.mark.medium
class TestConformance:
    def test_every_vecf32_set_site_is_an_asserted_chokepoint(self):
        assert enumerate_vecf32_write_sites() == ASSERTED_SITES

    def test_the_arm_harness_write_statements_are_issued_only_by_write_vectors(self):
        tree = ast.parse((FUSED_MEMORY_ROOT / 'src/fused_memory/arm_harness/graph_copy.py').read_text())
        issuers = {
            function.name
            for function in ast.walk(tree)
            if isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef)
            for node in ast.walk(function)
            if (isinstance(node, ast.Attribute) and node.attr == 'write')
            or (isinstance(node, ast.Name) and node.id.endswith('_EMBEDDINGS_CYPHER') and node.id.startswith('WRITE_'))
        }

        assert issuers == {'_write_vectors'}

    def test_the_reembed_write_statements_are_issued_only_by_write_graph_vectors(self):
        """A ``GraphVectorProperty.write`` is a statement, read and never called; a called ``.write`` is another method."""
        issuers = set()
        for path in sorted(REEMBED_PACKAGE.glob('*.py')):
            tree = ast.parse(path.read_text())
            called = {id(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)}
            issuers.update(
                (path.name, function.name)
                for function in ast.walk(tree)
                if isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef)
                for node in ast.walk(function)
                if isinstance(node, ast.Attribute) and node.attr == 'write' and id(node) not in called
            )

        assert issuers == {('graph_writes.py', 'write_graph_vectors')}

    @pytest.mark.parametrize('method', EXEMPT_WIDTH_PRESERVING_COPIES)
    def test_every_exempt_copy_site_still_exists(self, method):
        assert callable(getattr(GraphitiBackend, method, None))


@pytest.mark.parametrize('method', ['update_node_embedding'])
class TestGraphitiEmbeddingUpdates:
    @pytest.mark.asyncio
    async def test_a_vector_of_another_width_is_refused_before_any_graph_call(
        self, mock_config, make_backend, make_graph_mock, method,
    ):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'g': graph}))
        width = mock_config.embedder.dimensions

        with pytest.raises(EmbedderWidthMismatch) as caught:
            await getattr(backend, method)('uuid-1', [0.5] * (width + 1), group_id='g')

        assert (caught.value.family, caught.value.container, caught.value.configured, caught.value.live) == (
            ContainerFamily.GRAPH, 'g', width, width + 1,
        )
        graph.query.assert_not_awaited()
        graph.ro_query.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_vector_of_the_configured_width_reaches_the_graph_unchanged(
        self, mock_config, make_backend, make_graph_mock, method,
    ):
        graph = make_graph_mock([])
        backend = make_backend(mock_config, graph_access=FakeGraphAccess({'g': graph}))
        embedding = [0.25] * mock_config.embedder.dimensions

        await getattr(backend, method)('uuid-1', embedding, group_id='g')

        graph.query.assert_awaited_once()
        assert graph.query.call_args.args[1]['embedding'] == embedding
