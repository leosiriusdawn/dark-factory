"""The escalators package holds the write-path escalation filers, and importing any of them in a fresh interpreter loads nothing beyond its C3 layer (task 9771, PRD C10)."""

from pathlib import Path

import pytest
from _import_closure import SRC, modules_loaded_by_importing
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]

_FUSED_MEMORY_DIR = SRC / 'fused_memory'
_PACKAGE_DIR = _FUSED_MEMORY_DIR / 'escalators'
_PACKAGE = 'fused_memory.escalators'

_WRITE_PATH_FILERS = frozenset({
    'folded_escalation',
    'entity_mint_storm_escalator',
    'mem0_update_storm_escalator',
    'referent_repair_storm_escalator',
    'candidate_key_escalation',
})

_LAYER_MATES = ('fused_memory.models', 'fused_memory.config')

_ESCALATORS_MODULES = [
    pytest.param(_PACKAGE, _PACKAGE_DIR / '__init__.py', id='escalators-package'),
    *(
        pytest.param(f'{_PACKAGE}.{stem}', _PACKAGE_DIR / f'{stem}.py', id=stem)
        for stem in sorted(_WRITE_PATH_FILERS)
    ),
]


def _top_level_units() -> tuple[str, ...]:
    packages = (
        f'fused_memory.{directory.name}'
        for directory in _FUSED_MEMORY_DIR.iterdir()
        if (directory / '__init__.py').is_file()
    )
    modules = (
        f'fused_memory.{source.stem}'
        for source in _FUSED_MEMORY_DIR.glob('*.py')
        if source.name != '__init__.py'
    )
    return tuple(sorted((*packages, *modules)))


@pytest.fixture(scope='module')
def top_level_units() -> tuple[str, ...]:
    return _top_level_units()


@pytest.fixture(scope='module')
def layer_closure(top_level_units) -> frozenset[str]:
    """Every top-level unit that importing escalators' layer-mates already loads."""
    closure = frozenset().union(
        *(modules_loaded_by_importing(mate, top_level_units).loaded for mate in _LAYER_MATES)
    )
    assert 'fused_memory.models' in closure, f'the layer closure {sorted(closure)} lost models'
    return closure


def test_the_package_holds_the_five_write_path_filers():
    stems = {source.stem for source in _PACKAGE_DIR.glob('*.py') if source.name != '__init__.py'}

    assert stems == _WRITE_PATH_FILERS


@pytest.mark.parametrize(('module', 'source_file'), _ESCALATORS_MODULES)
def test_importing_it_loads_nothing_beyond_its_layer(
    module, source_file, top_level_units, layer_closure
):
    probe = modules_loaded_by_importing(module, top_level_units)

    assert Path(probe.file).resolve() == source_file
    beyond_the_layer = set(probe.loaded) - layer_closure - {_PACKAGE}
    assert beyond_the_layer == set(), (
        f'importing {module} loaded {sorted(beyond_the_layer)}, '
        f'outside its C3 layer {sorted(layer_closure | {_PACKAGE})}'
    )
