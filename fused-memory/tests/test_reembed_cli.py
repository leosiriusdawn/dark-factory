"""The re-embed CLI: one dispatch table, the registry header first, and exit codes 0/1/2/3."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from _mock_openai_server import mock_openai_server
from _reembed_fixtures import (
    ScriptedGraph,
    SeededCollection,
    TaskSeed,
    engine_stores,
    entity_nodes,
    points_of_width,
    project_root,
    relates_to_edges,
    resolved_registry,
    seeded_qdrant,
    write_task_store,
)
from shared.testing_own_time import run_on_own_time

from fused_memory.config.embedder_scope import EmbedderScopeConfig
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.reembed import cli
from fused_memory.maintenance.reembed.cache import EmbeddingCache
from fused_memory.maintenance.reembed.context import RunContext
from fused_memory.maintenance.reembed.profiles import ReembedProfile, load_profile

pytestmark = pytest.mark.medium

MODEL = 'granite-test'
W = 4
PREFIX = '_test_reembed_cli'
GRAPH = '_test_reembed_cli_graph'
_ENTRY_POINT_BUDGET_S = 120.0


class ContextOpener:
    """An injected ``open_context`` yielding one RunContext, recording each profile it was given."""

    def __init__(self, context: RunContext | None = None, *, error: BaseException | None = None) -> None:
        self.context = context
        self.error = error
        self.profiles: list[ReembedProfile | None] = []

    @contextlib.asynccontextmanager
    async def __call__(self, profile: ReembedProfile | None) -> AsyncIterator[RunContext]:
        self.profiles.append(profile)
        if self.error is not None:
            raise self.error
        assert self.context is not None
        yield self.context


async def _context(tmp_path: Path, mock_config: FusedMemoryConfig, *, stray: bool = False) -> RunContext:
    alpha = project_root(tmp_path, 'alpha')
    await write_task_store(alpha, {'master': (TaskSeed('Fix the parser', 'it drops quotes'),)})
    collections = [
        SeededCollection(f'{PREFIX}_alpha', W, points_of_width(W, [{'data': 'one\ntwo'}, {'data': 'three'}])),
        SeededCollection('task_curator_alpha', W, points_of_width(W, [{}])),
    ]
    if stray:
        collections.append(SeededCollection('stray', W, points_of_width(W, [{}])))
    nodes = entity_nodes(['alice', 'bob'], width=W)
    graph = ScriptedGraph(nodes=nodes, edges=relates_to_edges(['f1', 'f2'], width=W, nodes=nodes))
    config = mock_config.model_copy(deep=True)
    config.mem0.collection_prefix = PREFIX
    config.embedder_scope = EmbedderScopeConfig(extra_projects=[GRAPH], excluded=[])
    stores = engine_stores({GRAPH: graph}, await seeded_qdrant(collections))
    return RunContext(config, resolved_registry(alpha, source='cli test registry'), stores)


def _target(base_url: str) -> str:
    return json.dumps({'model': MODEL, 'base_url': base_url, 'dims': W})


def _main(argv: list[str], opener: ContextOpener) -> int:
    return cli.main(argv, open_context=opener)


class TestCensus:
    def test_json_carries_the_registry_and_exits_0_when_clean(self, tmp_path, mock_config, capsys):
        opener = ContextOpener(asyncio.run(_context(tmp_path, mock_config)))

        code = _main(['census', '--json'], opener)

        document = json.loads(capsys.readouterr().out)
        assert code == 0
        assert document['registry']['source'] == 'cli test registry'
        assert document['registry']['root_count'] == 1
        assert opener.profiles == [None]

    def test_an_unclassified_container_exits_1(self, tmp_path, mock_config, capsys):
        opener = ContextOpener(asyncio.run(_context(tmp_path, mock_config, stray=True)))

        code = _main(['census', '--json'], opener)

        assert code == 1
        assert json.loads(capsys.readouterr().out)['clean'] is False

    def test_text_opens_with_the_registry_header(self, tmp_path, mock_config, capsys):
        context = asyncio.run(_context(tmp_path, mock_config))

        code = _main(['census'], ContextOpener(context))

        assert code == 0
        assert capsys.readouterr().out.splitlines()[0] == context.registry.header()

    def test_a_profile_is_loaded_and_handed_to_open_context(self, tmp_path, mock_config):
        profile_path = tmp_path / 'scratch.yaml'
        profile_path.write_text(
            'name: scratch\nconfig_path: config.yaml\nfalkordb_uri: redis://localhost:6380\n'
            'qdrant_url: http://localhost:6334\nmcp_endpoint: http://127.0.0.1:9/mcp\n'
            f'registry:\n  source: inline\n  primary_root: {tmp_path}\n'
        )
        opener = ContextOpener(asyncio.run(_context(tmp_path, mock_config)))

        _main(['census', '--profile', str(profile_path)], opener)

        assert opener.profiles == [load_profile(str(profile_path))]


class TestPrepare:
    def test_it_fills_the_cache_and_exits_0(self, tmp_path, mock_config, monkeypatch, capsys):
        monkeypatch.delenv(cli.API_KEY_VARIABLE, raising=False)
        context = asyncio.run(_context(tmp_path, mock_config))
        cache_path = tmp_path / 'cache.sqlite'
        with mock_openai_server() as server:
            server.served_models = [MODEL]
            server.embedding_len = W
            code = _main(
                ['prepare', '--target', _target(server.base_url), '--cache', str(cache_path), '--batch-size', '2'],
                ContextOpener(context),
            )

        assert code == 0
        assert capsys.readouterr().out.splitlines()[0] == context.registry.header()
        with EmbeddingCache.open_existing(cache_path) as cache:
            assert len(cache) == 7

    @pytest.mark.parametrize(
        ('reembed_key', 'sent'),
        [
            pytest.param('target-key', 'target-key', id='reembed-key'),
            pytest.param(None, cli.PLACEHOLDER_API_KEY, id='placeholder'),
        ],
    )
    def test_only_the_reembed_key_reaches_the_target_never_the_openai_key(
        self, tmp_path, mock_config, monkeypatch, reembed_key, sent,
    ):
        monkeypatch.setenv('OPENAI_API_KEY', 'sk-operator-openai-key')
        if reembed_key is None:
            monkeypatch.delenv(cli.API_KEY_VARIABLE, raising=False)
        else:
            monkeypatch.setenv(cli.API_KEY_VARIABLE, reembed_key)
        context = asyncio.run(_context(tmp_path, mock_config))
        with mock_openai_server() as server:
            server.served_models = [MODEL]
            server.embedding_len = W
            _main(
                ['prepare', '--target', _target(server.base_url), '--cache', str(tmp_path / 'cache.sqlite')],
                ContextOpener(context),
            )

        authorizations = {
            value
            for request in server.requests
            for name, value in request['headers'].items()
            if name.lower() == 'authorization'
        }
        assert authorizations == {f'Bearer {sent}'}

    @pytest.mark.parametrize(
        'argv',
        [
            pytest.param(['prepare', '--cache', 'CACHE'], id='no-target'),
            pytest.param(['prepare', '--target', _target('http://127.0.0.1:9/v1')], id='no-cache'),
            pytest.param(['prepare', '--target', '{"model": ', '--cache', 'CACHE'], id='invalid-target'),
        ],
    )
    def test_bad_arguments_exit_2_without_touching_the_cache(self, tmp_path, argv, capsys):
        cache_path = tmp_path / 'cache.sqlite'
        opener = ContextOpener()

        code = _main([str(cache_path) if arg == 'CACHE' else arg for arg in argv], opener)

        assert code == 2
        assert not cache_path.exists()
        assert opener.profiles == []


class TestBoundary:
    def test_a_failure_inside_a_command_exits_3_with_its_type_and_no_traceback(self, capsys):
        code = _main(['census'], ContextOpener(error=ConnectionError('falkordb refused')))

        captured = capsys.readouterr()
        assert code == 3
        error = json.loads(captured.out.strip().splitlines()[-1])
        assert error == {'error_type': 'ConnectionError', 'error': 'falkordb refused'}
        assert 'Traceback' not in captured.out + captured.err

    def test_an_unknown_subcommand_exits_2(self):
        assert _main(['rewind'], ContextOpener()) == 2

    def test_every_command_has_a_subparser_listed_in_help(self, capsys):
        assert _main(['--help'], ContextOpener()) == 0
        listed = capsys.readouterr().out
        assert {'census', 'prepare'} <= {command.name for command in cli.COMMANDS}
        for command in cli.COMMANDS:
            assert command.name in listed
            assert _main([command.name, '--help'], ContextOpener()) == 0

    def test_the_module_entry_point_lists_both_subcommands(self):
        result = run_on_own_time(
            [sys.executable, '-m', 'fused_memory.maintenance.reembed', '--help'], budget=_ENTRY_POINT_BUDGET_S,
        )

        assert result.returncode == 0, result.stderr
        assert 'census' in result.stdout and 'prepare' in result.stdout
