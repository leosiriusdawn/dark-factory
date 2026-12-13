"""scripts/embedder_width_report.py: the read-only C0 + C2 report behind β2's pre-merge live proof (task 6800).

Drives the script's ``main`` over injected store doubles. The registry comes only
from the command line; the doubles record every store call, so the read-only
claim is checked against what the report actually asked the stores.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_helpers import load_script_module
from _graph_access_fake import (
    FakeGraphAccess,
    HangingRawGraph,
    fake_falkordb,
    with_backend_budgets,
)
from qdrant_client.models import Distance, VectorParams
from redis.exceptions import ResponseError
from shared.project_layout import KNOWN_PROJECT_ROOTS_ENV

from fused_memory.backends import graphiti_client

pytestmark = pytest.mark.whole_tree_guard

_SCRIPT = Path(__file__).resolve().parents[1] / 'scripts' / 'embedder_width_report.py'
report = load_script_module(_SCRIPT, mod_name='embedder_width_report')

WIDTH = 1536
GRAPH_READS = {'ro_query'}
QDRANT_READS = {'collection_exists', 'get_collection', 'get_collections', 'count'}
_OUTER_GUARD_S = 5.0


def _raw_graph(error: Exception | None = None) -> MagicMock:
    raw = MagicMock()
    raw.ro_query = AsyncMock(side_effect=error, return_value=SimpleNamespace(result_set=[[1]]))
    return raw


def _collection_info(size: int) -> SimpleNamespace:
    return SimpleNamespace(config=SimpleNamespace(params=SimpleNamespace(
        vectors=VectorParams(size=size, distance=Distance.COSINE),
    )))


def _qdrant(sizes: dict[str, int], points: dict[str, int] | None = None) -> MagicMock:
    qdrant = MagicMock()
    qdrant.get_collections = AsyncMock(
        return_value=SimpleNamespace(collections=[SimpleNamespace(name=name) for name in sizes]),
    )
    qdrant.collection_exists = AsyncMock(side_effect=lambda name: name in sizes)
    qdrant.get_collection = AsyncMock(side_effect=lambda name: _collection_info(sizes[name]))
    qdrant.count = AsyncMock(side_effect=lambda name, **_: SimpleNamespace(count=(points or {}).get(name, 0)))
    return qdrant


class _Stores:
    """An opener of the doubles; records the addresses it was asked to open."""

    def __init__(self, graphs: dict[str, MagicMock], qdrant: MagicMock) -> None:
        self.graphs = graphs
        self.qdrant = qdrant
        self.opened: list[tuple[str, str]] = []

    @contextlib.asynccontextmanager
    async def __call__(self, falkordb_uri: str, qdrant_url: str):
        self.opened.append((falkordb_uri, qdrant_url))
        yield report.ReportStores(graph_access=FakeGraphAccess(self.graphs), qdrant=self.qdrant)

    def store_calls(self) -> set[str]:
        calls = {call[0].split('.')[0] for raw in self.graphs.values() for call in raw.method_calls}
        return calls | {call[0].split('.')[0] for call in self.qdrant.method_calls}


@pytest.fixture
def roots(tmp_path) -> tuple[Path, Path]:
    alpha, beta = tmp_path / 'alpha', tmp_path / 'beta'
    alpha.mkdir()
    beta.mkdir()
    return alpha, beta


@pytest.fixture(autouse=True)
def _a_registry_in_the_environment(tmp_path, monkeypatch):
    """A registry in the environment the report must ignore."""
    gamma = tmp_path / 'gamma'
    gamma.mkdir()
    monkeypatch.setenv(KNOWN_PROJECT_ROOTS_ENV, str(gamma))
    monkeypatch.setenv('PROJECT_ROOT', str(gamma))


def _run(stores: _Stores, roots: tuple[Path, Path], capsys, *extra: str) -> tuple[int, dict]:
    alpha, beta = roots
    code = report.main(
        ['--primary-root', str(alpha), '--known-roots', f'{alpha},{beta}', *extra], open_stores=stores,
    )
    return code, json.loads(capsys.readouterr().out)


def _clean_stores(**overrides: MagicMock) -> _Stores:
    graphs = {'alpha': _raw_graph(), 'beta': _raw_graph(), '_test_fixture': _raw_graph(), **overrides}
    qdrant = _qdrant({'fused_alpha': WIDTH, 'task_curator_alpha': WIDTH, 'task_curator_test_x': 768})
    return _Stores(graphs, qdrant)


def test_a_clean_store_set_reports_every_in_scope_verdict_ok_and_exits_zero(roots, capsys):
    stores = _clean_stores()

    code, document = _run(stores, roots, capsys)

    assert code == 0
    assert document['ok'] is True
    assert document['configured_width'] == WIDTH
    assert document['root_count'] == 2
    verdicts = {(v['family'], v['container']): v['outcome'] for v in document['verdicts']}
    assert verdicts == {
        ('graph', 'alpha'): 'ok',
        ('graph', 'beta'): 'ok',
        ('qdrant_mem0', 'fused_alpha'): 'ok',
        ('qdrant_curator', 'task_curator_alpha'): 'ok',
    }
    assert {e['container'] for e in document['scope']['excluded']} == {'_test_fixture', 'task_curator_test_x'}
    assert document['scope']['unclassified'] == []
    assert stores.store_calls() <= GRAPH_READS | QDRANT_READS
    stores.graphs['_test_fixture'].ro_query.assert_not_awaited()


def test_the_registry_comes_only_from_the_command_line(roots, capsys):
    alpha, beta = roots

    _code, document = _run(_clean_stores(), roots, capsys)

    assert document['registry'] == {'primary_root': str(alpha), 'extra_roots': [str(alpha), str(beta)]}
    assert 'gamma' not in json.dumps(document['scope'])


def test_store_addresses_default_to_the_loaded_config_and_are_overridable(roots, capsys):
    from fused_memory.config.schema import FusedMemoryConfig

    config = FusedMemoryConfig()
    defaulted, overridden = _clean_stores(), _clean_stores()

    _run(defaulted, roots, capsys)
    _run(overridden, roots, capsys, '--falkordb-uri', 'redis://127.0.0.1:6380', '--qdrant-url', 'http://q:1')

    assert defaulted.opened == [(config.graphiti.falkordb.uri, config.mem0.qdrant_url)]
    assert overridden.opened == [('redis://127.0.0.1:6380', 'http://q:1')]


def test_a_mismatched_graph_exits_non_zero(roots, capsys):
    stores = _clean_stores(beta=_raw_graph(ResponseError('Vector dimension mismatch, expected 1536 but got 768')))

    code, document = _run(stores, roots, capsys)

    assert code != 0
    assert document['ok'] is False
    assert {v['container']: v['outcome'] for v in document['verdicts']}['beta'] == 'mismatch'


def test_an_unknown_verdict_exits_non_zero(roots, capsys):
    stores = _clean_stores(alpha=_raw_graph(TimeoutError('probe timed out')))

    code, document = _run(stores, roots, capsys)

    assert code != 0
    assert {v['container']: v['outcome'] for v in document['verdicts']}['alpha'] == 'unknown'


def test_an_unclassified_container_exits_non_zero_without_being_probed(roots, capsys):
    stores = _clean_stores(orphan_graph=_raw_graph())

    code, document = _run(stores, roots, capsys)

    assert code != 0
    assert [u['container'] for u in document['scope']['unclassified']] == ['orphan_graph']
    assert 'orphan_graph' not in {v['container'] for v in document['verdicts']}
    assert stores.store_calls() <= GRAPH_READS | QDRANT_READS


def test_each_verdict_carries_how_long_its_probe_took(roots, capsys):
    _code, document = _run(_clean_stores(), roots, capsys)

    assert all(isinstance(v['probe_seconds'], float) and v['probe_seconds'] >= 0 for v in document['verdicts'])


def test_any_failure_to_finish_the_report_exits_three_naming_its_cause(roots, capsys):
    stores = _clean_stores()
    stores.qdrant.get_collections = AsyncMock(side_effect=ConnectionError('qdrant refused the connection'))

    code, document = _run(stores, roots, capsys)

    assert code == report.EXIT_REPORT_FAILED == 3
    assert document == {
        'ok': False, 'report_failed': True,
        'error_type': 'ConnectionError', 'error': 'qdrant refused the connection',
    }


@pytest.mark.asyncio
async def test_live_stores_connect_to_the_given_falkordb_and_bound_writes_by_the_read_budget(
    mock_config, monkeypatch,
):
    connection = fake_falkordb({'g': HangingRawGraph()})
    connect = MagicMock(return_value=connection)
    monkeypatch.setattr(graphiti_client, 'FalkorDB', connect)
    configured = mock_config.model_copy(deep=True)
    configured.graphiti.falkordb.password = 'p'
    configured.graphiti.falkordb.socket_timeout_seconds = 12.5
    config = with_backend_budgets(configured, read_s=0.05, write_s=0.08)

    async with report.open_live_stores(
        'redis://scratch-host:6380', 'http://127.0.0.1:9', config=config,
    ) as stores:
        connect.assert_called_once_with(
            host='scratch-host', port=6380, password='p', socket_timeout=12.5,
        )
        with pytest.raises(TimeoutError) as write:
            await asyncio.wait_for(
                stores.graph_access.graph('g').query('CREATE (n)', op='probe'), timeout=_OUTER_GUARD_S,
            )

    assert str(write.value) == 'Graphiti probe timed out after 0.05s'
    connection.aclose.assert_awaited_once()
