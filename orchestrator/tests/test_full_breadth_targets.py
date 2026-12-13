"""Contract of orchestrator.full_breadth_targets.drop_foreign_test_targets.

Under a full-breadth pass every listed module runs its own leg, so a pytest
target lying in ANOTHER listed module's tree, which that module's leg also
collects, is dropped from the leg that reaches into it, and runs once, under
its owner's leg. When the owner's leg does not collect it, it is kept.
"""

from __future__ import annotations

from orchestrator.config import ModuleConfig
from orchestrator.full_breadth_targets import (
    collected_test_targets,
    drop_foreign_test_targets,
    target_covers,
)
from orchestrator.verify_cmd import parse_config_command

SCRIPTS_UNION = (
    'uv run --project shared pytest tests/scripts/ scripts/tests/ --tb=short -q '
    '--timeout=300 --import-mode=importlib -n auto --dist loadgroup'
)
TESTS_SCRIPTS = 'uv run --project shared pytest tests/scripts/ --tb=short -q --timeout=300 -n auto --dist loadgroup'


def _scripts() -> ModuleConfig:
    return ModuleConfig(
        prefix='scripts',
        test_command=SCRIPTS_UNION,
        lint_command='uv run --project shared ruff check scripts/',
        type_check_command='uv run --project shared pyright scripts/',
    )


def _tests_scripts() -> ModuleConfig:
    return ModuleConfig(prefix='tests/scripts', test_command=TESTS_SCRIPTS)


def _leg(prefix: str, test_command: str | None) -> ModuleConfig:
    return ModuleConfig(prefix=prefix, test_command=test_command)


def _targets(mc: ModuleConfig) -> tuple[str, ...]:
    assert mc.test_command is not None
    return parse_config_command(mc.test_command).targets


class TestTheLivePair:
    def test_the_union_leg_drops_the_tree_its_sibling_owns(self) -> None:
        scripts, tests_scripts = _scripts(), _tests_scripts()

        pruned_scripts, pruned_tests_scripts = drop_foreign_test_targets([scripts, tests_scripts])

        assert _targets(pruned_scripts) == ('scripts/tests/',)
        assert parse_config_command(pruned_scripts.test_command or '').base_flags == (
            parse_config_command(SCRIPTS_UNION).base_flags
        )
        assert pruned_tests_scripts is tests_scripts

    def test_lint_and_type_commands_are_never_touched(self) -> None:
        scripts = _scripts()

        pruned = drop_foreign_test_targets([scripts, _tests_scripts()])[0]

        assert pruned.lint_command == scripts.lint_command
        assert pruned.type_check_command == scripts.type_check_command
        assert pruned.prefix == scripts.prefix


def test_an_unlisted_owner_leaves_the_union_whole() -> None:
    scripts = _scripts()

    assert drop_foreign_test_targets([scripts])[0] is scripts


def test_a_target_in_the_legs_own_tree_is_kept() -> None:
    own = _leg('scripts', 'uv run --project shared pytest scripts/tests/ scripts/tests/test_x.py -q')

    assert drop_foreign_test_targets([own, _tests_scripts()])[0] is own


def test_the_deepest_listed_prefix_owns_a_path() -> None:
    third = _leg('other', 'uv run --project shared pytest other/tests/ tests/scripts/test_x.py -q')
    legs = [_leg('tests', 'uv run --project shared pytest tests/ -q'), _tests_scripts(), third]

    pruned = drop_foreign_test_targets(legs)[2]

    assert _targets(pruned) == ('other/tests/',)


class TestTargetsResolveAgainstTheCommandsWorkingDirectory:
    def test_a_directory_scoped_target_is_not_mistaken_for_a_root_tree(self) -> None:
        shared = _leg('shared', 'uv run --directory shared pytest tests/ --tb=short -q')

        assert drop_foreign_test_targets([shared, _leg('tests', 'uv run pytest tests/')])[0] is shared

    def test_a_parent_relative_target_resolves_into_its_owner(self) -> None:
        shared = _leg('shared', 'uv run --directory shared pytest tests/ ../tests/scripts/ --tb=short -q')

        pruned = drop_foreign_test_targets([shared, _tests_scripts()])[0]

        assert _targets(pruned) == ('tests/',)


def test_a_node_id_target_is_owned_by_its_file() -> None:
    leg = _leg('scripts', 'uv run --project shared pytest scripts/tests/ tests/scripts/test_x.py::test_y -q')

    pruned = drop_foreign_test_targets([leg, _tests_scripts()])[0]

    assert _targets(pruned) == ('scripts/tests/',)


class TestATargetIsDroppedOnlyWhenItsOwnersLegRunsIt:
    def test_an_owner_with_no_test_command(self) -> None:
        scripts = _scripts()

        assert drop_foreign_test_targets([scripts, _leg('tests/scripts', None)])[0] is scripts

    def test_an_owner_whose_targets_are_narrower_than_its_prefix(self) -> None:
        scripts = _scripts()
        owner = _leg('tests/scripts', 'uv run --project shared pytest tests/scripts/test_a.py -q')

        assert drop_foreign_test_targets([scripts, owner])[0] is scripts

    def test_an_owner_whose_command_cannot_be_read(self) -> None:
        scripts = _scripts()
        owner = _leg('tests/scripts', f'{TESTS_SCRIPTS} && echo done')

        assert drop_foreign_test_targets([scripts, owner])[0] is scripts

    def test_an_owner_running_one_node_of_a_file_does_not_cover_the_file(self) -> None:
        leg = _leg('scripts', 'uv run --project shared pytest scripts/tests/ tests/scripts/test_a.py -q')
        owner = _leg('tests/scripts', 'uv run --project shared pytest tests/scripts/test_a.py::test_x -q')

        assert drop_foreign_test_targets([leg, owner])[0] is leg

    def test_an_owner_running_the_file_covers_its_nodes(self) -> None:
        leg = _leg('scripts', 'uv run --project shared pytest scripts/tests/ tests/scripts/test_a.py::test_x -q')
        owner = _leg('tests/scripts', 'uv run --project shared pytest tests/scripts/test_a.py -q')

        assert _targets(drop_foreign_test_targets([leg, owner])[0]) == ('scripts/tests/',)

    def test_a_target_stays_run_when_its_owners_covering_target_is_dropped_too(self) -> None:
        leg = _leg('scripts', 'uv run --project shared pytest scripts/tests/ tests/scripts/test_a.py -q')
        owner = _leg('tests/scripts', 'uv run --project shared pytest tests/scripts/test_b.py tests/ -q')
        legs = [leg, owner, _leg('tests', 'uv run --project shared pytest tests/ -q')]

        pruned = drop_foreign_test_targets(legs)

        assert [_targets(mc) for mc in pruned] == [('scripts/tests/',), ('tests/scripts/test_b.py',), ('tests/',)]
        assert _uncovered(legs, pruned) == []


def _uncovered(before: list[ModuleConfig], after: list[ModuleConfig]) -> list[str]:
    run_after = [target for mc in after for target in collected_test_targets(mc) or ()]
    return [
        target
        for mc in before
        for target in collected_test_targets(mc) or ()
        if not any(target_covers(outer, target) for outer in run_after)
    ]


def test_a_leg_whose_every_target_is_foreign_keeps_its_command() -> None:
    leg = _leg('scripts', 'uv run --project shared pytest tests/scripts/ -q')

    assert drop_foreign_test_targets([leg, _tests_scripts()])[0] is leg


class TestCommandsItCannotReadAreUntouched:
    def test_a_non_pytest_test_command(self) -> None:
        leg = _leg('scripts', 'bash scripts/run_tests.sh tests/scripts/ scripts/tests/')

        assert drop_foreign_test_targets([leg, _tests_scripts()])[0] is leg

    def test_a_raw_retained_chain(self) -> None:
        chain = f'{SCRIPTS_UNION} && echo done'
        assert parse_config_command(chain).raw is not None
        leg = _leg('scripts', chain)

        assert drop_foreign_test_targets([leg, _tests_scripts()])[0] is leg

    def test_no_test_command(self) -> None:
        leg = _leg('scripts', None)

        assert drop_foreign_test_targets([leg, _tests_scripts()])[0] is leg


def test_it_is_idempotent() -> None:
    once = drop_foreign_test_targets([_scripts(), _tests_scripts()])

    assert drop_foreign_test_targets(once) == once


def test_output_order_equals_input_order() -> None:
    legs = [_tests_scripts(), _leg('shared', 'uv run --directory shared pytest tests/'), _scripts()]

    assert [mc.prefix for mc in drop_foreign_test_targets(legs)] == ['tests/scripts', 'shared', 'scripts']
