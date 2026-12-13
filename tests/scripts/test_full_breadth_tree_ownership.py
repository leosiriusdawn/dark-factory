"""Under a full-breadth pass, the live registry runs every test tree under exactly one leg.

A full-breadth pass (verify.run_full_verification, and the merge gate at
merge_verify_breadth 'full') runs every registered module's whole suite at
once, through orchestrator/src/orchestrator/full_breadth_targets.py::
drop_foreign_test_targets. Two legs naming the same tree run it twice (task
3383): this guard reads the registry the orchestrator really discovers and
fails on any pair that would still overlap after that pruning, including a
future one.
"""

from __future__ import annotations

import itertools
import posixpath
from collections.abc import Callable

import pytest
from orchestrator.config import ModuleConfig
from orchestrator.full_breadth_targets import drop_foreign_test_targets
from orchestrator.verify_cmd import ToolKind, parse_config_command

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]


def _collected_paths(mc: ModuleConfig) -> tuple[str, ...]:
    """The repo-relative paths a leg's pytest command collects; empty when it cannot be read."""
    if mc.test_command is None:
        return ()
    cmd = parse_config_command(mc.test_command)
    if cmd.tool is not ToolKind.PYTEST or cmd.raw is not None:
        return ()
    return tuple(
        posixpath.normpath(posixpath.join(cmd.cwd_rel or '', target.split('::', 1)[0])).rstrip('/')
        for target in cmd.targets
    )


def _nests(inner: str, outer: str) -> bool:
    return inner == outer or inner.startswith(outer + '/')


@pytest.fixture
def full_breadth_legs(discover_module_configs: Callable[[], dict[str, ModuleConfig]]) -> dict[str, tuple[str, ...]]:
    pruned = drop_foreign_test_targets(list(discover_module_configs().values()))
    return {mc.prefix: _collected_paths(mc) for mc in pruned}


def test_no_two_full_breadth_legs_collect_the_same_tree(full_breadth_legs: dict[str, tuple[str, ...]]) -> None:
    overlaps = [
        f'{leg_a} collects {path_a}, {leg_b} collects {path_b}'
        for (leg_a, paths_a), (leg_b, paths_b) in itertools.permutations(sorted(full_breadth_legs.items()), 2)
        for path_a in paths_a
        for path_b in paths_b
        if _nests(path_a, path_b)
    ]
    assert not overlaps, (
        'a full-breadth pass would run these trees twice. Give the tree one owning '
        'leg, or make sure drop_foreign_test_targets can drop it:\n' + '\n'.join(overlaps)
    )


def test_tests_scripts_is_collected_by_its_own_leg_alone(full_breadth_legs: dict[str, tuple[str, ...]]) -> None:
    collectors = sorted(
        leg for leg, paths in full_breadth_legs.items() if any(_nests('tests/scripts', path) for path in paths)
    )

    assert collectors == ['tests/scripts']


def test_scripts_tests_is_collected_by_the_scripts_leg(full_breadth_legs: dict[str, tuple[str, ...]]) -> None:
    assert 'scripts/tests' in full_breadth_legs['scripts']
