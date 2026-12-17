"""fused-memory resolves a project id exactly as ``shared.project_id`` does.

Every fused-memory entry point that turns a raw id or a root into a stored id
must agree with the one rule, and its folded form must agree with the cockpit
fold (invariant I2). Contract: plans/review-all-s14-shared-leaves-prd.md (B4).
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
import pytest_asyncio
import yaml
from pydantic import ValidationError
from shared.project_id import fold_project_token, normalize_project_id, project_id_for_root

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.project_prefix_registry import ProjectPrefixRegistry
from fused_memory.models.scope import (
    ORCHESTRATOR_CONFIG_NAME,
    Scope,
    build_known_projects_map,
    read_declared_project_id,
    resolve_project_id,
)
from fused_memory.utils.validation import PathShapedProjectIdError, canonicalize_project_id

RAW_IDS = ['Know-Live', 'dark--factory', 'Dark_Factory', 'df', 'reify']

PATH_SHAPED_ID = '-home-leo-x'

raw_ids = pytest.mark.parametrize('raw', RAW_IDS)


def _root_declaring(root: Path, project_id: str) -> Path:
    root.mkdir(parents=True)
    (root / ORCHESTRATOR_CONFIG_NAME).write_text(
        yaml.safe_dump({'project_id': project_id}), encoding='utf-8',
    )
    return root


registry_builders = pytest.mark.parametrize('registry_of', [
    lambda roots: build_known_projects_map('', extra_roots=roots),
    lambda roots: ProjectPrefixRegistry.from_roots(roots).project_to_root,
], ids=['known_projects_map', 'prefix_registry'])


@pytest.fixture
def some_dir(tmp_path):
    return _root_declaring(tmp_path / 'some-dir', 'declared_x')


@pytest.fixture
def mixed_roots(tmp_path, some_dir):
    agrees = _root_declaring(tmp_path / 'agrees-dir', 'agrees_dir')
    plain = tmp_path / 'plain-dir'
    plain.mkdir()
    return [str(some_dir), str(agrees), str(plain)]


@pytest_asyncio.fixture
async def backend(tmp_path):
    started = SqliteTaskBackend(TaskmasterConfig(project_root=str(tmp_path)))
    await started.start()
    yield started
    await started.close()


@raw_ids
def test_canonicalize_project_id_is_the_shared_rule(raw):
    assert canonicalize_project_id(raw) == normalize_project_id(raw)


@raw_ids
def test_scope_stores_the_shared_rule(raw):
    assert Scope(project_id=raw).project_id == normalize_project_id(raw)


@raw_ids
@pytest.mark.parametrize('suffix', ['', '/'], ids=['bare', 'trailing-slash'])
def test_resolve_project_id_agrees_with_project_id_for_root(raw, suffix):
    root = f'/srv/{raw}{suffix}'
    assert resolve_project_id(root) == project_id_for_root(root)


@raw_ids
def test_a_declared_project_id_is_read_through_the_shared_rule(raw, tmp_path):
    root = _root_declaring(tmp_path / 'checkout', raw)
    assert read_declared_project_id(root) == normalize_project_id(raw)


@raw_ids
@pytest.mark.asyncio
async def test_a_qualified_dependency_stores_the_shared_rule(raw, backend, tmp_path):
    project_root = str(tmp_path / 'proj')
    await backend.add_task(project_root=project_root, title='a')

    await backend.add_dependency('1', f'{raw}:13', project_root=project_root)

    task = await backend.get_task('1', project_root)
    assert task['metadata']['external_deps'] == [f'{normalize_project_id(raw)}:13']


@raw_ids
def test_the_canonical_id_folds_like_the_raw_token(raw):
    assert fold_project_token(canonicalize_project_id(raw)) == fold_project_token(raw)


@registry_builders
def test_every_registry_key_is_resolve_project_id_of_its_root(registry_of, mixed_roots):
    registry = registry_of(mixed_roots)

    assert set(registry) == {'some_dir', 'agrees_dir', 'plain_dir'}
    for project_id, root in registry.items():
        assert project_id == resolve_project_id(root)


@registry_builders
def test_a_registry_build_logs_one_error_naming_a_disagreeing_declaration(
    registry_of, mixed_roots, some_dir, caplog,
):
    with caplog.at_level(logging.ERROR, logger='fused_memory.models.scope'):
        registry_of(mixed_roots)

    (error,) = [
        r for r in caplog.records
        if r.name == 'fused_memory.models.scope' and r.levelno == logging.ERROR
    ]
    message = error.getMessage()
    assert str(some_dir.resolve()) in message
    assert 'declared_x' in message
    assert 'some_dir' in message


class TestAPathShapedIdIsStillRejected:
    def test_canonicalize_project_id_raises(self):
        with pytest.raises(PathShapedProjectIdError):
            canonicalize_project_id(PATH_SHAPED_ID)

    def test_scope_refuses_it(self):
        with pytest.raises(ValidationError):
            Scope(project_id=PATH_SHAPED_ID)

    def test_a_manifest_declaring_it_is_ignored(self, tmp_path):
        root = _root_declaring(tmp_path / 'checkout', PATH_SHAPED_ID)
        assert read_declared_project_id(root) is None
