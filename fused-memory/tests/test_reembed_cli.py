"""The re-embed CLI: one dispatch table, the registry header first, and exit codes 0/1/2/3."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from _mock_openai_server import mock_openai_server
from _reembed_fixtures import (
    SCENE_MODEL,
    SCENE_WIDTH,
    BackupScene,
    ScriptedGraph,
    SeededCollection,
    TaskSeed,
    backup_census_profile_yaml,
    backup_scene,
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
from fused_memory.embedder.width import ContainerFamily
from fused_memory.maintenance.reembed import cli
from fused_memory.maintenance.reembed.apply import (
    ApplyReport,
    BackupDoesNotCover,
    RecordRef,
    SourceIdentityMismatch,
    UnresolvableRecords,
    apply_mode,
)
from fused_memory.maintenance.reembed.backup import run_backup
from fused_memory.maintenance.reembed.backup_store import (
    BackupIdentity,
    BackupIncomplete,
    BackupStore,
)
from fused_memory.maintenance.reembed.cache import CacheIdentity, EmbeddingCache
from fused_memory.maintenance.reembed.context import RunContext
from fused_memory.maintenance.reembed.profiles import ReembedProfile, ResolvedRegistry, load_profile
from fused_memory.maintenance.reembed.sources import BackupSource, CacheSource, VectorSource
from fused_memory.maintenance.reembed.spec import EmbedderSpec, SpecClient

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


def _authorizations(requests: Sequence[dict[str, Any]]) -> set[str]:
    return {
        value
        for request in requests
        for name, value in request['headers'].items()
        if name.lower() == 'authorization'
    }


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

        assert _authorizations(server.requests) == {f'Bearer {sent}'}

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


TARGET_MODEL = 'granite-test'
W2 = 3


@dataclass(frozen=True)
class BackupRig:
    """Step-7's scene behind an injected opener, and a scratch profile whose artifacts dir holds the backup."""

    scene: BackupScene
    opener: ContextOpener
    profile: Path
    artifacts: Path

    @property
    def out(self) -> Path:
        return self.artifacts / 'b.sqlite'


@pytest.fixture
def backup_rig(tmp_path: Path, mock_config: FusedMemoryConfig) -> BackupRig:
    scene = asyncio.run(backup_scene(tmp_path / 'roots', mock_config))
    artifacts = tmp_path / 'artifacts'
    return BackupRig(
        scene,
        ContextOpener(RunContext(scene.config, scene.registry, scene.stores)),
        backup_census_profile_yaml(tmp_path, artifacts_dir=artifacts, primary_root=scene.alpha),
        artifacts,
    )


class TestBackup:
    def test_without_a_profile_it_exits_2_and_opens_nothing(self, tmp_path, capsys):
        opener = ContextOpener()

        code = _main(['backup', '--out', str(tmp_path / 'b.sqlite')], opener)

        assert code == 2
        assert opener.profiles == []
        assert '--profile' in capsys.readouterr().err

    @pytest.mark.parametrize(
        'out',
        [
            pytest.param(lambda artifacts: artifacts.parent / 'elsewhere' / 'b.sqlite', id='sibling-dir'),
            pytest.param(lambda artifacts: artifacts / '..' / 'b.sqlite', id='dot-dot-escape'),
        ],
    )
    def test_an_out_outside_the_artifacts_dir_exits_2_naming_it_before_opening_anything(
        self, backup_rig, out, capsys,
    ):
        target = out(backup_rig.artifacts)

        code = _main(['backup', '--profile', str(backup_rig.profile), '--out', str(target)], backup_rig.opener)

        captured = capsys.readouterr()
        assert code == 2
        assert backup_rig.opener.profiles == []
        assert 'BackupOutsideArtifactsDir' in captured.out + captured.err
        assert str(backup_rig.artifacts) in captured.out + captured.err
        assert not target.exists()

    def test_it_writes_a_complete_backup_and_prints_its_report_under_the_registry_header(self, backup_rig, capsys):
        code = _main(['backup', '--profile', str(backup_rig.profile), '--out', str(backup_rig.out)], backup_rig.opener)

        lines = capsys.readouterr().out.splitlines()
        assert code == 0
        assert lines[0] == backup_rig.scene.registry.header()
        assert str(backup_rig.out) in lines[-1]
        assert backup_rig.opener.profiles == [load_profile(str(backup_rig.profile))]
        with BackupStore.open_existing(backup_rig.out) as backup:
            assert backup.identity == BackupIdentity(SCENE_MODEL, SCENE_WIDTH)


@dataclass(frozen=True)
class ApplyCall:
    target: EmbedderSpec
    backup: Path
    source: VectorSource
    batch_size: int
    concurrency: int


class RecordingApply:
    """Stands in for run_apply: records what the CLI built, optionally embeds through the client, then returns or raises."""

    def __init__(self, *, error: Exception | None = None, embed: Sequence[str] = ()) -> None:
        self.error = error
        self.embed = tuple(embed)
        self.calls: list[ApplyCall] = []

    async def __call__(
        self,
        config: FusedMemoryConfig,
        registry: ResolvedRegistry,
        stores: Any,
        *,
        target: EmbedderSpec,
        backup: BackupStore,
        source: VectorSource,
        client: SpecClient,
        **_: Any,
    ) -> ApplyReport:
        self.calls.append(ApplyCall(target, backup.path, source, client.batch_size, client.concurrency))
        if self.embed:
            await client.embed(list(self.embed))
        if self.error is not None:
            raise self.error
        return ApplyReport(registry, apply_mode(backup.identity, target), target, (), 0)


@dataclass(frozen=True)
class ApplyRig:
    backup: BackupRig
    cache: Path
    run: RecordingApply

    def argv(self, base_url: str = 'http://127.0.0.1:9/v1', *extra: str, cache: bool = False) -> list[str]:
        target = json.dumps({'model': TARGET_MODEL, 'base_url': base_url, 'dims': W2})
        argv = ['apply', '--profile', str(self.backup.profile), '--target', target, '--backup', str(self.backup.out)]
        return [*argv, *(['--cache', str(self.cache)] if cache else []), *extra]


def _apply_rig(backup_rig: BackupRig, monkeypatch: pytest.MonkeyPatch, run: RecordingApply) -> ApplyRig:
    scene = backup_rig.scene
    asyncio.run(run_backup(scene.config, scene.registry, scene.stores, out=backup_rig.out))
    cache = backup_rig.artifacts / 'cache.sqlite'
    EmbeddingCache.open(cache, model=TARGET_MODEL, dims=W2).close()
    monkeypatch.setattr(cli, 'run_apply', run)
    return ApplyRig(backup_rig, cache, run)


class TestApply:
    def test_without_a_profile_it_exits_2_and_opens_nothing(self, tmp_path, capsys):
        opener = ContextOpener()
        target = json.dumps({'model': TARGET_MODEL, 'base_url': 'http://127.0.0.1:9/v1', 'dims': W2})

        code = _main(['apply', '--target', target, '--backup', str(tmp_path / 'b.sqlite')], opener)

        assert code == 2
        assert opener.profiles == []
        assert '--profile' in capsys.readouterr().err

    @pytest.mark.parametrize(
        'drop',
        [pytest.param('--target', id='no-target'), pytest.param('--backup', id='no-backup')],
    )
    def test_a_missing_required_argument_exits_2_and_opens_nothing(self, backup_rig, monkeypatch, drop):
        rig = _apply_rig(backup_rig, monkeypatch, RecordingApply())
        argv = rig.argv()
        at = argv.index(drop)

        code = _main([*argv[:at], *argv[at + 2:]], backup_rig.opener)

        assert code == 2
        assert backup_rig.opener.profiles == []
        assert rig.run.calls == []

    @pytest.mark.parametrize(
        ('with_cache', 'expected'),
        [
            pytest.param(True, (CacheSource, CacheIdentity(TARGET_MODEL, W2)), id='cache-source'),
            pytest.param(False, (BackupSource, BackupIdentity(SCENE_MODEL, SCENE_WIDTH)), id='backup-source'),
        ],
    )
    def test_the_cache_option_selects_the_vector_source(self, backup_rig, monkeypatch, with_cache, expected):
        rig = _apply_rig(backup_rig, monkeypatch, RecordingApply())

        code = _main(rig.argv(cache=with_cache), backup_rig.opener)

        assert code == 0
        [call] = rig.run.calls
        source_type, identity = expected
        assert type(call.source) is source_type
        assert call.source.identity == identity
        assert call.backup == backup_rig.out
        assert call.target == EmbedderSpec(model=TARGET_MODEL, base_url='http://127.0.0.1:9/v1', dims=W2)
        assert backup_rig.opener.profiles == [load_profile(str(backup_rig.profile))]

    def test_it_prints_the_report_under_the_registry_header(self, backup_rig, monkeypatch, capsys):
        rig = _apply_rig(backup_rig, monkeypatch, RecordingApply())

        code = _main(rig.argv(cache=True), backup_rig.opener)

        assert code == 0
        assert capsys.readouterr().out.splitlines()[0] == backup_rig.scene.registry.header()

    def test_batch_size_and_concurrency_reach_the_spec_client(self, backup_rig, monkeypatch):
        rig = _apply_rig(backup_rig, monkeypatch, RecordingApply())

        _main(rig.argv('http://127.0.0.1:9/v1', '--batch-size', '5', '--concurrency', '2'), backup_rig.opener)

        [call] = rig.run.calls
        assert (call.batch_size, call.concurrency) == (5, 2)

    @pytest.mark.parametrize(
        'error',
        [
            pytest.param(lambda out: BackupIncomplete(out, 'its complete marker is gone'), id='backup-incomplete'),
            pytest.param(
                lambda out: SourceIdentityMismatch(source=(SCENE_MODEL, SCENE_WIDTH), target=(TARGET_MODEL, W2)),
                id='source-identity-mismatch',
            ),
            pytest.param(lambda out: BackupDoesNotCover(out, [(ContainerFamily.GRAPH, 'g')]), id='backup-does-not-cover'),
            pytest.param(
                lambda out: UnresolvableRecords([RecordRef(ContainerFamily.GRAPH, 'g', 'name_embedding', 'n1')]),
                id='unresolvable-records',
            ),
        ],
    )
    def test_a_refusal_exits_3_with_one_json_error_line(
        self, backup_rig, monkeypatch, capsys, error: Callable[[Path], Exception],
    ):
        raised = error(backup_rig.out)
        rig = _apply_rig(backup_rig, monkeypatch, RecordingApply(error=raised))

        code = _main(rig.argv(cache=True), backup_rig.opener)

        captured = capsys.readouterr()
        assert code == 3
        assert json.loads(captured.out.strip().splitlines()[-1]) == {
            'error_type': type(raised).__name__, 'error': str(raised),
        }
        assert 'Traceback' not in captured.out + captured.err

    def test_a_partial_backup_is_refused_before_any_store_is_opened(self, backup_rig, monkeypatch, capsys):
        rig = _apply_rig(backup_rig, monkeypatch, RecordingApply())
        partial = backup_rig.artifacts / 'b2.sqlite.partial'
        partial.write_bytes(backup_rig.out.read_bytes())
        argv = rig.argv()
        argv[argv.index('--backup') + 1] = str(partial)

        code = _main(argv, backup_rig.opener)

        assert code == 3
        assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])['error_type'] == 'BackupIncomplete'
        assert backup_rig.opener.profiles == []
        assert rig.run.calls == []

    @pytest.mark.parametrize(
        ('reembed_key', 'sent'),
        [
            pytest.param('target-key', 'target-key', id='reembed-key'),
            pytest.param(None, cli.PLACEHOLDER_API_KEY, id='placeholder'),
        ],
    )
    def test_only_the_reembed_key_reaches_the_target_never_the_openai_key(
        self, backup_rig, monkeypatch, reembed_key, sent,
    ):
        monkeypatch.setenv('OPENAI_API_KEY', 'sk-operator-openai-key')
        if reembed_key is None:
            monkeypatch.delenv(cli.API_KEY_VARIABLE, raising=False)
        else:
            monkeypatch.setenv(cli.API_KEY_VARIABLE, reembed_key)
        rig = _apply_rig(backup_rig, monkeypatch, RecordingApply(embed=['a changed fact']))
        with mock_openai_server() as server:
            server.served_models = [TARGET_MODEL]
            server.embedding_len = W2
            code = _main(rig.argv(server.base_url), backup_rig.opener)

        assert code == 0
        assert _authorizations(server.requests) == {f'Bearer {sent}'}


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
        assert {'census', 'prepare', 'backup', 'apply'} <= {command.name for command in cli.COMMANDS}
        for command in cli.COMMANDS:
            assert command.name in listed
            assert _main([command.name, '--help'], ContextOpener()) == 0

    def test_the_module_entry_point_lists_every_subcommand(self):
        result = run_on_own_time(
            [sys.executable, '-m', 'fused_memory.maintenance.reembed', '--help'], budget=_ENTRY_POINT_BUDGET_S,
        )

        assert result.returncode == 0, result.stderr
        for name in ('census', 'prepare', 'backup', 'apply'):
            assert name in result.stdout
