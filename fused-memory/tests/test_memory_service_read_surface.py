"""MemoryService's C7 read surface, journaled remove_edges and the boundary-16 scan (task 9203, S26 μ).

Every case drives a real ``MemoryService`` built over doubles the test holds:
``g`` is a ``make_backend`` GraphitiBackend with stubbed reads, ``m`` a
``MagicMock(spec=Mem0Backend)``.  Assertions are made on those held doubles,
never through the service.
"""

from __future__ import annotations

import ast
import importlib.util
import inspect
import json
import pathlib
import textwrap
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.models.scope import Scope
from fused_memory.services.graph_mutations import RemoveEdgesResult
from fused_memory.services.id_resolver import IdResolver
from fused_memory.services.memory_reads import StoreInventory
from fused_memory.services.memory_service import MemoryService
from fused_memory.services.write_journal import WriteJournal

#: Enrolled in the whole-tree guard family for the boundary-16 scan below,
#: whose outcome turns on modules this file does not import.
pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]

_PROJECT = 'reify'


@pytest.fixture
def g(make_backend, mock_config):
    return make_backend(mock_config)


@pytest.fixture
def m():
    return MagicMock(spec=Mem0Backend)


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'wj_read_surface')
    await j.initialize()
    yield j
    await j.close()


@pytest.fixture
def svc(build_memory_service, mock_config, g, m, journal):
    return build_memory_service(mock_config, graphiti=g, mem0=m, write_journal=journal)


async def _write_ops(journal: WriteJournal, operation: str) -> list[dict]:
    rows = await journal.get_stored_ops_since('2000-01-01T00:00:00')
    return [r for r in rows if r['operation'] == operation]


class TestGraphReadDelegates:
    @pytest.mark.asyncio
    async def test_valid_edges_for_node(self, svc, g):
        edges = [{'uuid': 'e1'}]
        g.get_valid_edges_for_node = AsyncMock(return_value=edges)

        assert await svc.valid_edges_for_node('n1', project_id=_PROJECT) is edges
        g.get_valid_edges_for_node.assert_awaited_once_with('n1', group_id=_PROJECT)

    @pytest.mark.asyncio
    async def test_enumerate_valid_edges(self, svc, g):
        answer = ({'n': []}, object())
        g.enumerate_all_valid_edges = AsyncMock(return_value=answer)

        assert await svc.enumerate_valid_edges(project_id=_PROJECT) is answer
        g.enumerate_all_valid_edges.assert_awaited_once_with(group_id=_PROJECT)

    @pytest.mark.asyncio
    async def test_enumerate_valid_edges_mentioning(self, svc, g):
        answer = ({'n': []}, object())
        g.enumerate_valid_edges_mentioning = AsyncMock(return_value=answer)

        assert await svc.enumerate_valid_edges_mentioning('42', project_id=_PROJECT) is answer
        g.enumerate_valid_edges_mentioning.assert_awaited_once_with('42', group_id=_PROJECT)

    @pytest.mark.asyncio
    async def test_find_duplicate_entity_nodes(self, svc, g):
        nodes = [{'uuid': 'u1', 'edge_count': 0}]
        g.find_duplicate_entity_nodes = AsyncMock(return_value=nodes)

        assert await svc.find_duplicate_entity_nodes('tasks 42', project_id=_PROJECT) is nodes
        g.find_duplicate_entity_nodes.assert_awaited_once_with('tasks 42', group_id=_PROJECT)

    @pytest.mark.asyncio
    async def test_list_graph_indices(self, svc, g):
        records = [{'label': 'Entity', 'field': 'name'}]
        g.list_indices = AsyncMock(return_value=records)

        assert await svc.list_graph_indices(project_id=_PROJECT) is records
        g.list_indices.assert_awaited_once_with(group_id=_PROJECT)


class TestListMemories:
    @pytest.mark.asyncio
    async def test_reads_mem0_get_all_for_the_project_scope(self, svc, m):
        answer = {'results': [{'id': 'x'}]}
        m.get_all = AsyncMock(return_value=answer)

        assert await svc.list_memories(project_id=_PROJECT, limit=7) is answer
        m.get_all.assert_awaited_once_with(Scope(project_id=_PROJECT), limit=7)


class TestListGraphIds:
    @pytest.mark.asyncio
    async def test_lists_the_graph_store_alone(self, svc, g, m):
        g.list_graphs = AsyncMock(return_value=['reify', 'dark_factory'])
        m.list_projects = AsyncMock(return_value=[])

        assert await svc.list_graph_ids() == ('reify', 'dark_factory')
        m.list_projects.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_graph_store_failure_raises(self, svc, g):
        g.list_graphs = AsyncMock(side_effect=ConnectionError('falkor down'))

        with pytest.raises(ConnectionError, match='falkor down'):
            await svc.list_graph_ids()


class TestStoreInventory:
    @pytest.mark.asyncio
    async def test_both_stores_answer(self, svc, g, m):
        g.list_graphs = AsyncMock(return_value=['reify', 'dark_factory'])
        m.list_projects = AsyncMock(return_value=[('reify', 'fm_reify')])

        inventory = await svc.store_inventory()

        assert inventory == StoreInventory(
            graph_ids=('reify', 'dark_factory'), graphiti_error=None,
            mem0_projects=(('reify', 'fm_reify'),), mem0_error=None,
        )

    @pytest.mark.asyncio
    async def test_graphiti_failure_leaves_mem0_half_intact(self, svc, g, m):
        g.list_graphs = AsyncMock(side_effect=ConnectionError('falkor down'))
        m.list_projects = AsyncMock(return_value=[('reify', 'fm_reify')])

        inventory = await svc.store_inventory()

        assert inventory.graph_ids is None
        assert inventory.graphiti_error == 'falkor down'
        assert inventory.mem0_projects == (('reify', 'fm_reify'),)
        assert inventory.mem0_error is None

    @pytest.mark.asyncio
    async def test_mem0_failure_leaves_graphiti_half_intact(self, svc, g, m):
        g.list_graphs = AsyncMock(return_value=['reify'])
        m.list_projects = AsyncMock(side_effect=ConnectionError('qdrant down'))

        inventory = await svc.store_inventory()

        assert inventory.graph_ids == ('reify',)
        assert inventory.graphiti_error is None
        assert inventory.mem0_projects is None
        assert inventory.mem0_error == 'qdrant down'

    @pytest.mark.asyncio
    async def test_a_store_past_its_timeout_is_a_failed_half(self, svc, g, m):
        import asyncio

        async def hang():
            await asyncio.Event().wait()

        g.list_graphs = AsyncMock(side_effect=hang)
        m.list_projects = AsyncMock(return_value=[])

        inventory = await svc.store_inventory(timeout_seconds=0.01)

        assert inventory.graph_ids is None
        assert inventory.graphiti_error
        assert inventory.mem0_projects == ()

    def test_both_halves_of_a_pair_set_is_refused_naming_both_values(self):
        with pytest.raises(ValueError, match=r"graphiti.*\('a',\).*'x'"):
            StoreInventory(
                graph_ids=('a',), graphiti_error='x', mem0_projects=(), mem0_error=None,
            )

    def test_neither_half_of_a_pair_set_is_refused(self):
        with pytest.raises(ValueError, match='mem0'):
            StoreInventory(
                graph_ids=(), graphiti_error=None, mem0_projects=None, mem0_error=None,
            )


class TestIdResolver:
    @pytest.mark.asyncio
    async def test_resolves_prefixes_over_the_services_own_stores(self, svc, g, m, mock_config):
        full = 'bff81530-0000-4000-8000-000000000001'

        async def pages(*_args, **_kwargs):
            yield MagicMock(id=full)

        m.scroll_collection_pages = MagicMock(side_effect=pages)
        m.get_points_by_ids = AsyncMock(return_value={full: {'data': 'hello'}})
        g.entity_uuids_with_prefix = AsyncMock(return_value=[])
        g.edge_uuids_with_prefix = AsyncMock(return_value=[])

        resolver = svc.id_resolver()
        resolution = await resolver.resolve_prefix(_PROJECT, 'bff81530')

        assert isinstance(resolver, IdResolver)
        assert resolution.outcome == 'unique'
        assert m.scroll_collection_pages.call_args.args[0] == (
            f'{mock_config.mem0.collection_prefix}_{_PROJECT}'
        )
        g.entity_uuids_with_prefix.assert_awaited_once_with('bff81530', group_id=_PROJECT)
        g.edge_uuids_with_prefix.assert_awaited_once_with('bff81530', group_id=_PROJECT)


class TestRemoveEdges:
    @pytest.mark.asyncio
    async def test_delegates_and_journals_one_row(self, svc, g, journal):
        g.bulk_remove_edges = AsyncMock(return_value=1)

        result = await svc.remove_edges(('e1', 'e2'), project_id=_PROJECT, reason='cleanup_stale_edges')

        assert result == RemoveEdgesResult(requested=2, removed=1)
        g.bulk_remove_edges.assert_awaited_once_with(['e1', 'e2'], group_id=_PROJECT)
        rows = await _write_ops(journal, 'remove_edges')
        assert len(rows) == 1
        assert rows[0]['success'] == 1
        assert rows[0]['project_id'] == _PROJECT
        assert json.loads(rows[0]['params']) == {
            'uuids': ['e1', 'e2'], 'reason': 'cleanup_stale_edges',
        }

    @pytest.mark.asyncio
    async def test_a_raising_backend_journals_failure_and_reraises(self, svc, g, journal):
        g.bulk_remove_edges = AsyncMock(side_effect=RuntimeError('boom'))

        with pytest.raises(RuntimeError, match='boom'):
            await svc.remove_edges(['e1'], project_id=_PROJECT, reason='verify_zombie_edges')

        rows = await _write_ops(journal, 'remove_edges')
        assert len(rows) == 1
        assert rows[0]['success'] == 0
        assert 'boom' in rows[0]['error']

    @pytest.mark.asyncio
    async def test_empty_uuids_touch_nothing(self, svc, g, journal):
        g.bulk_remove_edges = AsyncMock(return_value=0)

        result = await svc.remove_edges([], project_id=_PROJECT, reason='cleanup_stale_edges')

        assert result == RemoveEdgesResult(requested=0, removed=0)
        g.bulk_remove_edges.assert_not_awaited()
        assert await _write_ops(journal, 'remove_edges') == []


class TestGetStatusOverStoreInventory:
    @pytest.mark.asyncio
    async def test_connected_sections_and_counts(self, svc, g, m):
        g.list_graphs = AsyncMock(return_value=['reify'])
        g.node_count = AsyncMock(return_value=5)
        m.list_projects = AsyncMock(return_value=[('reify', 'fm_reify')])
        m.count = AsyncMock(return_value=3)

        status = await svc.get_status()

        assert status['graphiti']['connected'] is True
        assert status['mem0'] == {'connected': True}
        assert status['projects'] == {'reify': {'graphiti_nodes': 5, 'mem0_memories': 3}}

    @pytest.mark.asyncio
    async def test_disconnected_sections_carry_the_error(self, svc, g, m):
        g.list_graphs = AsyncMock(side_effect=ConnectionError('falkor down'))
        m.list_projects = AsyncMock(side_effect=ConnectionError('qdrant down'))

        status = await svc.get_status()

        assert status['graphiti']['connected'] is False
        assert status['graphiti']['error'] == 'falkor down'
        assert 'server_settings' in status['graphiti']
        assert status['mem0'] == {'connected': False, 'error': 'qdrant down'}
        assert status['projects'] == {}


# ---------------------------------------------------------------------------
# Boundary 16: the backends are reached only through the service, and every
# in-process graph mutation goes through it (or a journaled maintenance op).
# ---------------------------------------------------------------------------

_FM_ROOT = pathlib.Path(__file__).resolve().parent.parent
_PACKAGE_ROOT = _FM_ROOT / 'src' / 'fused_memory'
_TESTS_ROOT = _FM_ROOT / 'tests'

BACKEND_ATTRS = frozenset({'graphiti', 'mem0'})
PRIVATE_BACKEND_ATTRS = frozenset({'_graphiti', '_mem0'})

#: GraphitiBackend mutators that are NOT also MemoryService public methods.
#: A name-only scan cannot see receiver types, so a name the service also
#: exposes (update_edge, delete_entity, merge_entities, ...) would flag the
#: service's own legitimate callers.
GRAPHITI_MUTATORS = frozenset({
    'remove_episode',
    'remove_edge',
    'bulk_remove_edges',
    'dedup_valid_edges_for_node',
    'redirect_node_edges',
    'redirect_node_mentions',
    'rename_entity_node',
    'rebuild_entity_from_edges',
    'update_node_summary',
    'update_node_name',
    'update_node_embedding',
    'update_edge_embedding',
    'ensure_indices',
    'drop_index',
    'drop_vector_index',
    'drop_vector_indices',
    '_detach_delete_entity_node',
})

_BACKEND_OWNER = 'services/memory_service.py'
_REACH_EXEMPT_FILES = frozenset({_BACKEND_OWNER, 'config/schema.py'})
_MUTATOR_ALLOWED_FILES = frozenset({
    _BACKEND_OWNER,
    'services/episode_identity.py',
    'services/graph_mutations.py',
    'services/memory_mutations.py',
    'services/corroboration_commentary.py',
})
_MUTATOR_ALLOWED_DIRS = ('backends/', 'arm_harness/')
_JOURNALED_MUTATION_DIR = 'maintenance/'


def _dotted(node: ast.expr) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return f'{_dotted(node.value)}.{node.attr}'
    return '<expr>'


def _names_a_config(receiver: str) -> bool:
    last = receiver.rsplit('.', 1)[-1].lower()
    return 'config' in last or 'cfg' in last or last == 'sourcestore'


def _callee_name(call: ast.expr) -> str | None:
    if not isinstance(call, ast.Call):
        return None
    if isinstance(call.func, ast.Name):
        return call.func.id
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return None


def _annotates_maintenance_stores(annotation: ast.expr | None) -> bool:
    if isinstance(annotation, ast.Constant):
        return annotation.value == 'MaintenanceStores'
    return annotation is not None and _dotted(annotation).rsplit('.', 1)[-1] == 'MaintenanceStores'


def _maintenance_stores_bindings(tree: ast.Module) -> set[str]:
    """Names holding a MaintenanceStores, not a service.

    Those bound by ``with maintenance_stores(...) as <name>``, and parameters
    annotated ``MaintenanceStores``.
    """
    with_bound = {
        item.optional_vars.id
        for node in ast.walk(tree)
        if isinstance(node, (ast.With, ast.AsyncWith))
        for item in node.items
        if _callee_name(item.context_expr) == 'maintenance_stores'
        and isinstance(item.optional_vars, ast.Name)
    }
    annotated = {
        node.arg
        for node in ast.walk(tree)
        if isinstance(node, ast.arg) and _annotates_maintenance_stores(node.annotation)
    }
    return with_bound | annotated


def backend_reach_sites(tree: ast.Module, rel: str) -> list[tuple[str, int]]:
    """Rule (i): every ``<x>.graphiti`` / ``<x>.mem0`` read and getattr/hasattr of them.

    *rel* is the module path relative to the fused_memory package. The
    service module and the config schema are exempt, as are config receivers,
    the SourceStore enum and the MaintenanceStores a ``maintenance_stores``
    block binds (its fields are the backends that block built and injected).
    """
    if rel in _REACH_EXEMPT_FILES:
        return []
    stores_names = _maintenance_stores_bindings(tree)
    hits: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Attribute)
            and node.attr in BACKEND_ATTRS
            and isinstance(node.ctx, ast.Load)
        ):
            receiver = _dotted(node.value)
            if not _names_a_config(receiver) and receiver not in stores_names:
                hits.append((f'{receiver}.{node.attr}', node.lineno))
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in ('getattr', 'hasattr')
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value in BACKEND_ATTRS
        ):
            hits.append((f'{node.func.id}({_dotted(node.args[0])}, {node.args[1].value!r})', node.lineno))
    return hits


def mutator_call_sites(tree: ast.Module, rel: str) -> list[tuple[str, int]]:
    """Rule (ii): every GRAPHITI_MUTATORS call outside the allowlist.

    Under maintenance/ a call is allowed only lexically inside a
    ``with journaled_op(...)`` / ``with journaled_ops.journaled_op(...)`` block.
    """
    if rel in _MUTATOR_ALLOWED_FILES or rel.startswith(_MUTATOR_ALLOWED_DIRS):
        return []
    journal_exempt = rel.startswith(_JOURNALED_MUTATION_DIR)
    hits: list[tuple[str, int]] = []

    def visit(node: ast.AST, journaled: bool) -> None:
        if isinstance(node, (ast.With, ast.AsyncWith)) and any(
            _callee_name(item.context_expr) == 'journaled_op' for item in node.items
        ):
            for item in node.items:
                visit(item.context_expr, journaled)
            for statement in node.body:
                visit(statement, True)
            return
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in GRAPHITI_MUTATORS
            and not (journal_exempt and journaled)
        ):
            hits.append((node.func.attr, node.lineno))
        for child in ast.iter_child_nodes(node):
            visit(child, journaled)

    visit(tree, False)
    return hits


_SERVICE_MODULE = 'fused_memory.services.memory_service'


def _import_targets(node: ast.Import | ast.ImportFrom, package: str) -> list[str]:
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    base = importlib.util.resolve_name('.' * node.level + (node.module or ''), package)
    return [base, *(f'{base}.{alias.name}' for alias in node.names)]


def service_import_sites(tree: ast.Module, package: str) -> list[int]:
    """Line of every import of the service module, function bodies and ``if TYPE_CHECKING:`` blocks included.

    *package* is the scanned module's own package, which anchors its relative imports.
    """
    return [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom))
        and any(
            target == _SERVICE_MODULE or target.startswith(f'{_SERVICE_MODULE}.')
            for target in _import_targets(node, package)
        )
    ]


def private_backend_reads(tree: ast.Module) -> list[tuple[str, int]]:
    """Rule (iii): every ``._graphiti`` / ``._mem0`` read on a receiver other than ``self``."""
    return [
        (f'{_dotted(node.value)}.{node.attr}', node.lineno)
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and node.attr in PRIVATE_BACKEND_ATTRS
        and not (isinstance(node.value, ast.Name) and node.value.id == 'self')
    ]


def _package_modules() -> list[tuple[str, ast.Module]]:
    return [
        (path.relative_to(_PACKAGE_ROOT).as_posix(), ast.parse(path.read_text()))
        for path in sorted(_PACKAGE_ROOT.rglob('*.py'))
    ]


def _parse(tmp_path: pathlib.Path, source: str) -> ast.Module:
    module = tmp_path / 'seeded.py'
    module.write_text(textwrap.dedent(source))
    return ast.parse(module.read_text())


@pytest.mark.medium
class TestBoundary16OverTheTree:
    def test_the_package_walk_sees_the_modules_the_rules_name(self):
        rels = {rel for rel, _ in _package_modules()}
        assert {
            _BACKEND_OWNER,
            'services/episode_identity.py',
            'services/graph_mutations.py',
            'services/memory_mutations.py',
            'services/memory_reads.py',
            'reconciliation/degenerate_task_node_sweep.py',
            'maintenance/reindex.py',
        } <= rels

    def test_rule_i_no_backend_reach_outside_the_service(self):
        hits = {
            rel: sites for rel, tree in _package_modules()
            if (sites := backend_reach_sites(tree, rel))
        }
        assert hits == {}

    def test_rule_ii_no_graph_mutator_outside_the_allowlist(self):
        hits = {
            rel: sites for rel, tree in _package_modules()
            if (sites := mutator_call_sites(tree, rel))
        }
        assert hits == {}

    def test_rule_iii_no_test_reads_a_private_backend(self):
        hits = {
            path.relative_to(_TESTS_ROOT).as_posix(): sites
            for path in sorted(_TESTS_ROOT.rglob('*.py'))
            if (sites := private_backend_reads(ast.parse(path.read_text())))
        }
        assert hits == {}

    @pytest.mark.parametrize(
        'collaborator',
        ['episode_identity.py', 'graph_mutations.py', 'memory_mutations.py', 'memory_reads.py'],
    )
    def test_a_service_collaborator_imports_no_service(self, collaborator):
        tree = ast.parse((_PACKAGE_ROOT / 'services' / collaborator).read_text())
        assert service_import_sites(tree, 'fused_memory.services') == []


class TestGraphitiMutatorsConstant:
    def test_every_name_is_a_graphiti_backend_attribute(self):
        assert [n for n in sorted(GRAPHITI_MUTATORS) if not hasattr(GraphitiBackend, n)] == []

    def test_no_name_is_a_memory_service_public_method(self):
        public = {name for name, _ in inspect.getmembers(MemoryService) if not name.startswith('_')}
        assert GRAPHITI_MUTATORS & public == set()

    def test_the_bare_detach_delete_is_not_public(self):
        assert not hasattr(GraphitiBackend, 'delete_entity_node')


class TestBackendsArePrivate:
    @pytest.mark.parametrize('attr', sorted(BACKEND_ATTRS))
    def test_a_built_service_exposes_no_backend_attribute(self, svc, attr):
        assert not hasattr(svc, attr)


class TestBoundary16SeededFixtures:
    """INV-10: each rule flags a seeded violation, so a scan that flags nothing cannot pass."""

    def test_service_backend_read_is_flagged(self, tmp_path):
        tree = _parse(tmp_path, 'async def f(svc):\n    await svc.graphiti.search()\n')
        assert backend_reach_sites(tree, 'reconciliation/seeded.py') == [('svc.graphiti', 2)]

    def test_getattr_of_a_backend_is_flagged(self, tmp_path):
        tree = _parse(tmp_path, "def f(svc):\n    return getattr(svc, 'mem0')\n")
        assert backend_reach_sites(tree, 'server/seeded.py') == [("getattr(svc, 'mem0')", 2)]

    def test_config_graphiti_section_is_not_flagged(self, tmp_path):
        tree = _parse(tmp_path, 'def f(config):\n    return config.graphiti.falkordb\n')
        assert backend_reach_sites(tree, 'server/seeded.py') == []

    def test_maintenance_stores_fields_are_not_flagged(self, tmp_path):
        tree = _parse(tmp_path, """
            async def run():
                async with maintenance_stores() as stores:
                    return stores.graphiti
        """)
        assert backend_reach_sites(tree, 'maintenance/seeded.py') == []

    def test_a_parameter_annotated_maintenance_stores_is_not_flagged(self, tmp_path):
        tree = _parse(tmp_path, """
            class Manager:
                def __init__(self, stores: MaintenanceStores) -> None:
                    self.backend = stores.graphiti
        """)
        assert backend_reach_sites(tree, 'maintenance/seeded.py') == []

    def test_the_same_field_off_another_binding_is_flagged(self, tmp_path):
        tree = _parse(tmp_path, """
            async def run(stores):
                async with open_service() as svc:
                    return stores.graphiti
        """)
        assert backend_reach_sites(tree, 'maintenance/seeded.py') == [('stores.graphiti', 4)]

    def test_reconciliation_bulk_remove_edges_is_flagged(self, tmp_path):
        tree = _parse(tmp_path, 'async def f(backend):\n    await backend.bulk_remove_edges([], group_id="g")\n')
        assert mutator_call_sites(tree, 'reconciliation/seeded.py') == [('bulk_remove_edges', 2)]

    def test_unjournaled_maintenance_mutation_is_flagged(self, tmp_path):
        tree = _parse(tmp_path, 'async def f(backend):\n    await backend.update_node_embedding("u", [], group_id="g")\n')
        assert mutator_call_sites(tree, 'maintenance/seeded.py') == [('update_node_embedding', 2)]

    @pytest.mark.parametrize('opener', ['journaled_op', 'journaled_ops.journaled_op'])
    def test_journaled_maintenance_mutation_is_not_flagged(self, tmp_path, opener):
        tree = _parse(tmp_path, f"""
            async def f(backend, journal):
                async with {opener}(journal, 'reindex', {{}}) as op:
                    await backend.update_node_embedding('u', [], group_id='g')
        """)
        assert mutator_call_sites(tree, 'maintenance/seeded.py') == []

    def test_a_journal_block_outside_maintenance_does_not_exempt(self, tmp_path):
        tree = _parse(tmp_path, """
            async def f(backend, journal):
                async with journaled_op(journal, 'x', {}) as op:
                    await backend.remove_edge('e', group_id='g')
        """)
        assert mutator_call_sites(tree, 'reconciliation/seeded.py') == [('remove_edge', 4)]

    def test_test_reading_a_private_backend_is_flagged(self, tmp_path):
        tree = _parse(tmp_path, 'def test_x(svc):\n    assert svc._graphiti is not None\n')
        assert private_backend_reads(tree) == [('svc._graphiti', 2)]

    def test_self_private_backend_is_not_flagged(self, tmp_path):
        tree = _parse(tmp_path, 'class C:\n    def f(self):\n        return self._mem0\n')
        assert private_backend_reads(tree) == []

    @pytest.mark.parametrize('statement', [
        'from fused_memory.services.memory_service import MemoryService',
        'import fused_memory.services.memory_service as service_module',
        'from fused_memory.services import memory_service',
        'from .memory_service import MemoryService',
        'from . import memory_service',
        'from ..services.memory_service import MemoryService',
    ])
    def test_a_function_local_service_import_is_flagged(self, tmp_path, statement):
        tree = _parse(tmp_path, f'def f():\n    {statement}\n')
        assert service_import_sites(tree, 'fused_memory.services') == [2]

    def test_a_type_checking_service_import_is_flagged(self, tmp_path):
        tree = _parse(tmp_path, """
            from typing import TYPE_CHECKING

            if TYPE_CHECKING:
                from fused_memory.services.memory_service import MemoryService
        """)
        assert service_import_sites(tree, 'fused_memory.services') == [5]

    def test_prose_naming_the_service_is_not_flagged(self, tmp_path):
        tree = _parse(tmp_path, '''
            """Mirrors services/memory_service.py::MemoryService._record_content_amend."""
            from fused_memory.services.journaled_ops import journaled_op
            from . import memory_service_helpers
        ''')
        assert service_import_sites(tree, 'fused_memory.services') == []
