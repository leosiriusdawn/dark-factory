"""Re-embed run profiles and the project-registry resolution every engine run opens with."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from fused_memory.config.checkout_anchor import holds_fused_memory_checkout
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import ProjectRegistry
from fused_memory.maintenance.reembed.profiles import (
    DEFAULT_ARTIFACTS_DIR,
    PROFILES_DIR,
    InlineRegistry,
    LiveStatusRegistry,
    ProfileInvalid,
    ProfileNotFound,
    RegistryUnavailable,
    load_profile,
    resolve_registry,
)
from fused_memory.models.scope import ORCHESTRATOR_CONFIG_NAME

pytestmark = pytest.mark.whole_tree_guard

_TRACKED_CONFIG = Path(__file__).resolve().parents[1] / 'config' / 'config.yaml'


def _project_root(parent: Path, project_id: str) -> Path:
    root = parent / project_id
    root.mkdir()
    (root / ORCHESTRATOR_CONFIG_NAME).write_text(f'project_id: {project_id}\n')
    return root


def _write_profile(path: Path, body: str) -> Path:
    path.write_text(body)
    return path


_INLINE_PROFILE = """\
name: scratch
config_path: conf/config.yaml
falkordb_uri: redis://localhost:6380
qdrant_url: http://localhost:6334
mcp_endpoint: http://127.0.0.1:9/mcp
registry:
  source: inline
  primary_root: {primary}
  extra_roots: [{extra}]
"""


class StatusFetcher:
    def __init__(self, status: dict[str, Any]) -> None:
        self.status = status
        self.endpoints: list[str] = []

    async def __call__(self, endpoint: str) -> dict[str, Any]:
        self.endpoints.append(endpoint)
        return self.status


class TestTheTrackedLiveProfile:
    def test_it_names_the_live_endpoints(self):
        profile = load_profile('live')

        assert profile.name == 'live'
        assert profile.falkordb_uri == 'redis://localhost:6379'
        assert profile.qdrant_url == 'http://localhost:6333'
        assert profile.mcp_endpoint == 'http://127.0.0.1:8002/mcp'

    def test_its_config_path_is_the_tracked_config(self):
        profile = load_profile('live')

        assert profile.config_path == _TRACKED_CONFIG
        assert profile.config_path.is_file()

    def test_its_registry_comes_from_the_live_status(self):
        assert load_profile('live').registry == LiveStatusRegistry(source='live_status')


class TestOtherProfiles:
    def test_a_profile_loads_by_path_and_resolves_config_path_against_its_own_dir(
        self, tmp_path,
    ):
        path = _write_profile(
            tmp_path / 'scratch.yaml', _INLINE_PROFILE.format(primary='/p', extra='/e'),
        )

        profile = load_profile(str(path))

        assert profile.name == 'scratch'
        assert profile.config_path == (tmp_path / 'conf' / 'config.yaml').resolve()
        assert profile.registry == InlineRegistry(
            source='inline', primary_root='/p', extra_roots=('/e',),
        )

    @pytest.mark.parametrize(
        ('mutate', 'field'),
        [
            pytest.param(lambda body: body + 'surprise: 1\n', 'surprise', id='unknown-key'),
            pytest.param(
                lambda body: body.replace('qdrant_url: http://localhost:6334\n', ''),
                'qdrant_url', id='missing-key',
            ),
            pytest.param(
                lambda body: body.replace('source: inline', 'source: guesswork'),
                'source', id='unknown-registry-source',
            ),
        ],
    )
    def test_an_invalid_profile_raises_naming_the_field(self, tmp_path, mutate, field):
        body = mutate(_INLINE_PROFILE.format(primary='/p', extra='/e'))
        path = _write_profile(tmp_path / 'bad.yaml', body)

        with pytest.raises(ProfileInvalid) as raised:
            load_profile(str(path))

        assert field in str(raised.value)

    def test_an_unknown_name_lists_the_tracked_profiles(self):
        with pytest.raises(ProfileNotFound) as raised:
            load_profile('no-such-profile')

        tracked = sorted(path.stem for path in PROFILES_DIR.glob('*.yaml'))
        assert 'live' in tracked
        for name in tracked:
            assert name in str(raised.value)


class TestTheArtifactsDir:
    def test_the_default_is_the_checkouts_untracked_data_embedding_cutover(self):
        assert DEFAULT_ARTIFACTS_DIR.is_absolute()
        assert DEFAULT_ARTIFACTS_DIR.parts[-2:] == ('data', 'embedding-cutover')
        assert holds_fused_memory_checkout(DEFAULT_ARTIFACTS_DIR.parents[1])

    def test_the_tracked_live_profile_takes_the_default(self):
        assert load_profile('live').artifacts_dir == DEFAULT_ARTIFACTS_DIR

    def test_a_profile_without_one_takes_the_default(self, tmp_path):
        path = _write_profile(tmp_path / 'scratch.yaml', _INLINE_PROFILE.format(primary='/p', extra='/e'))

        assert load_profile(str(path)).artifacts_dir == DEFAULT_ARTIFACTS_DIR

    def test_a_relative_value_resolves_against_the_profile_files_own_dir(self, tmp_path):
        (tmp_path / 'profiles').mkdir()
        body = _INLINE_PROFILE.format(primary='/p', extra='/e') + 'artifacts_dir: ../artifacts\n'
        path = _write_profile(tmp_path / 'profiles' / 'scratch.yaml', body)

        assert load_profile(str(path)).artifacts_dir == (tmp_path / 'artifacts').resolve()

    def test_an_absolute_value_is_kept(self, tmp_path):
        body = _INLINE_PROFILE.format(primary='/p', extra='/e') + f'artifacts_dir: {tmp_path / "cutover"}\n'
        path = _write_profile(tmp_path / 'scratch.yaml', body)

        assert load_profile(str(path)).artifacts_dir == tmp_path / 'cutover'


class TestResolveRegistry:
    @pytest.mark.asyncio
    async def test_an_inline_registry_is_taken_from_the_profile(self, tmp_path):
        primary = _project_root(tmp_path, 'alpha')
        extra = _project_root(tmp_path, 'beta')
        profile = load_profile(str(_write_profile(
            tmp_path / 'scratch.yaml', _INLINE_PROFILE.format(primary=primary, extra=extra),
        )))
        fetch = StatusFetcher({})

        resolved = await resolve_registry(
            profile, config=FusedMemoryConfig(), fetch_status=fetch,
        )

        assert resolved.registry == ProjectRegistry(str(primary), (str(extra),))
        assert 'scratch' in resolved.source
        assert fetch.endpoints == []
        assert resolved.header().count('\n') == 0
        assert '2' in resolved.header() and resolved.source in resolved.header()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('wrapped', [False, True], ids=['bare', 'structured-content'])
    async def test_a_live_status_registry_is_read_from_get_status(self, tmp_path, wrapped):
        primary = _project_root(tmp_path, 'alpha')
        status = {'embedder': {'scope': {'registry': {
            'primary_root': str(primary), 'extra_roots': [],
        }}}}
        fetch = StatusFetcher({'result': status} if wrapped else status)
        profile = load_profile('live')

        resolved = await resolve_registry(
            profile, config=FusedMemoryConfig(), fetch_status=fetch,
        )

        assert fetch.endpoints == [profile.mcp_endpoint]
        assert resolved.registry == ProjectRegistry(str(primary), ())
        assert profile.mcp_endpoint in resolved.source
        assert resolved.as_status() == {
            'source': resolved.source,
            'root_count': 1,
            'primary_root': str(primary),
            'extra_roots': [],
        }

    @pytest.mark.asyncio
    async def test_a_status_without_the_registry_is_refused_never_falling_back(self):
        fetch = StatusFetcher({'embedder': {'scope': {}}})
        profile = load_profile('live')

        with pytest.raises(RegistryUnavailable) as raised:
            await resolve_registry(profile, config=FusedMemoryConfig(), fetch_status=fetch)

        assert profile.mcp_endpoint in str(raised.value)
        assert 'embedder.scope.registry' in str(raised.value)

    @pytest.mark.asyncio
    async def test_no_profile_reads_this_processs_environment_and_says_so(
        self, tmp_path, monkeypatch,
    ):
        primary = _project_root(tmp_path, 'alpha')
        extras = [_project_root(tmp_path, 'beta'), _project_root(tmp_path, 'gamma')]
        monkeypatch.setenv('PROJECT_ROOT', str(primary))
        monkeypatch.setenv('DASHBOARD_KNOWN_PROJECT_ROOTS', ','.join(str(e) for e in extras))
        fetch = StatusFetcher({})

        resolved = await resolve_registry(None, config=FusedMemoryConfig(), fetch_status=fetch)

        assert resolved.registry.primary_root == str(primary)
        assert resolved.registry.extra_roots == tuple(str(e) for e in extras)
        assert len(resolved.registry.projects()) == 3
        assert 'environment' in resolved.source and 'no profile' in resolved.source
        assert fetch.endpoints == []
        assert '3' in resolved.header()
