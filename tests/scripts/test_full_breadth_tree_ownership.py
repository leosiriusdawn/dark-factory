"""Under a full-breadth pass, the live registry runs every test tree under exactly one leg.

A full-breadth pass (verify.run_full_verification, and the merge gate at
merge_verify_breadth 'full') runs every registered module's whole suite at
once, through orchestrator/src/orchestrator/full_breadth_targets.py::
drop_foreign_test_targets. Two legs naming the same tree run it twice (task
3383). This guard reads the registry the orchestrator really discovers. It
fails when a leg's test command is one the pruning cannot read, when a tree is
run by no leg after the pruning, or when any pair, including a future one,
would still overlap after it.
"""

from __future__ import annotations

import itertools
from collections.abc import Callable

import pytest
from orchestrator.config import ModuleConfig
from orchestrator.full_breadth_targets import (
    collected_test_targets,
    drop_foreign_test_targets,
    target_covers,
)

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]


@pytest.fixture
def registry(discover_module_configs: Callable[[], dict[str, ModuleConfig]]) -> list[ModuleConfig]:
    return list(discover_module_configs().values())


@pytest.fixture
def full_breadth_legs(registry: list[ModuleConfig]) -> dict[str, tuple[str, ...]]:
    return {mc.prefix: collected_test_targets(mc) or () for mc in drop_foreign_test_targets(registry)}


def test_every_test_command_names_structured_pytest_targets(registry: list[ModuleConfig]) -> None:
    unreadable = sorted(mc.prefix for mc in registry if mc.test_command is not None and not collected_test_targets(mc))

    assert not unreadable, (
        'these legs run a test command that is not a structured pytest command '
        'naming its targets, so drop_foreign_test_targets neither prunes them nor '
        'credits them as an owner, and this guard cannot see what they collect: '
        f'{unreadable}'
    )


def test_pruning_leaves_every_collected_tree_run_by_some_leg(
    registry: list[ModuleConfig], full_breadth_legs: dict[str, tuple[str, ...]]
) -> None:
    run_after = [target for targets in full_breadth_legs.values() for target in targets]
    lost = sorted(
        f'{mc.prefix} collected {target}'
        for mc in registry
        for target in collected_test_targets(mc) or ()
        if not any(target_covers(outer, target) for outer in run_after)
    )

    assert not lost, 'a full-breadth pass would run these trees under no leg:\n' + '\n'.join(lost)


def test_no_two_full_breadth_legs_collect_the_same_tree(full_breadth_legs: dict[str, tuple[str, ...]]) -> None:
    overlaps = [
        f'{leg_a} collects {target_a}, {leg_b} collects {target_b}'
        for (leg_a, targets_a), (leg_b, targets_b) in itertools.permutations(sorted(full_breadth_legs.items()), 2)
        for target_a in targets_a
        for target_b in targets_b
        if target_covers(target_b, target_a)
    ]
    assert not overlaps, (
        'a full-breadth pass would run these trees twice. Give the tree one owning '
        'leg, or make sure drop_foreign_test_targets can drop it:\n' + '\n'.join(overlaps)
    )


def test_tests_scripts_is_collected_by_its_own_leg_alone(full_breadth_legs: dict[str, tuple[str, ...]]) -> None:
    collectors = sorted(
        leg for leg, targets in full_breadth_legs.items() if any(target_covers(target, 'tests/scripts') for target in targets)
    )

    assert collectors == ['tests/scripts']


def test_scripts_tests_is_collected_by_the_scripts_leg(full_breadth_legs: dict[str, tuple[str, ...]]) -> None:
    assert 'scripts/tests' in full_breadth_legs['scripts']
