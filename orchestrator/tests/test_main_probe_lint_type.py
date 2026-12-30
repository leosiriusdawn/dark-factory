"""The contagion guard re-runs only a failing verify's red lint and type units on main (task 12046).

``verify.verify_failure_is_preexisting_on_main`` runs for real. ``MainProbeHarness``
supplies only the probe worktree and the main SHA, and ``_LegSide`` stands in
for ``verify.run_verification`` on main, answering per module leg.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pytest
from _main_probe_doubles import MainProbeHarness
from _verify_artifact_fixtures import registry_config

from orchestrator import verify
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.main_probe_answer import MainProbeAnswer, MainProbeVerdict
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_evidence import (
    COMMAND_FIELD_BY_LEG,
    Leg,
    UnitFailure,
    VerifyUnit,
    module_leg_name,
    module_leg_of,
    module_leg_unit,
)

pytestmark = pytest.mark.medium

MAIN_SHA = 'c0ffee00' * 5
MODULES = {
    prefix: ModuleConfig(
        prefix=prefix, test_command=f'pytest {prefix.lower()}/tests',
        lint_command=f'ruff check {prefix}', type_check_command=f'pyright {prefix}',
    )
    for prefix in ('A', 'B')
}
TASK_FILES = ['A/src/a.py', 'B/src/b.py']

LINT = UnitFailure(FailureCategory.LINT_ERROR, 'Found 1 error.')
TYPE = UnitFailure(FailureCategory.TYPE_ERROR, '1 error, 0 warnings, 0 informations')
TEST = UnitFailure(FailureCategory.UNKNOWN_TEST_FAILURE, 'FAILED A/tests/test_a.py::test_x - AssertionError')


def _units(prefixes: tuple[str, ...], reds: Mapping[str, UnitFailure | None]) -> tuple[VerifyUnit, ...]:
    """A unit for every leg of *prefixes*, red with its failure where *reds* names it."""
    return tuple(_leg_unit(prefix, leg, reds) for prefix in prefixes for leg in Leg)


def _leg_unit(prefix: str, leg: Leg, reds: Mapping[str, UnitFailure | None]) -> VerifyUnit:
    name = module_leg_name(prefix, leg)
    return module_leg_unit(prefix, leg, 1 if name in reds else 0, failure=reds.get(name))


def _leg_rank(name: str) -> int:
    return list(Leg).index(_leg_of(name))


def _run_wide(reds: Mapping[str, UnitFailure | None]) -> tuple[str, str]:
    """The one category and joined hint a verify of *reds* reports, in leg order."""
    failures = [failure for _, failure in sorted(reds.items(), key=lambda item: _leg_rank(item[0])) if failure]
    return failures[0].category, ' | '.join(failure.cause_hint for failure in failures if failure.cause_hint)


def _leg_of(name: str) -> Leg:
    parsed = module_leg_of(name)
    assert parsed is not None
    return parsed[1]


class _LegSide:
    """Stands in for ``verify.run_verification`` on main: *red* maps a unit name to its failure there,
    and *ids* a module to the test ids its test leg fails there."""

    def __init__(self, red: Mapping[str, UnitFailure], ids: Mapping[str, list[str]] | None = None) -> None:
        self.red = red
        self.ids = ids or {}
        self.runs: list[ModuleConfig] = []

    async def run_verification(self, worktree, config, module_config=None, **kwargs) -> VerifyResult:
        assert module_config is not None
        self.runs.append(module_config)
        ran = [
            module_leg_name(module_config.prefix, leg)
            for leg, field in COMMAND_FIELD_BY_LEG.items() if getattr(module_config, field)
        ]
        reds = {name: self.red[name] for name in ran if name in self.red}
        units = tuple(_leg_unit(module_config.prefix, _leg_of(name), reds) for name in ran)
        ids = self.ids.get(module_config.prefix, []) if module_config.test_command else None
        id_fields = {
            'failing_test_ids': ids,
            'failing_test_ids_by_module': None if ids is None else {module_config.prefix: ids},
        }
        if not reds:
            return VerifyResult(
                passed=True, test_output='', lint_output='', type_output='', summary='All checks passed',
                category='passed', units=units, **id_fields,
            )
        category, cause_hint = _run_wide(reds)
        return VerifyResult(
            passed=False, test_output='', lint_output='', type_output='', summary='Failures: main side',
            category=category, cause_hint=cause_hint, units=units, **id_fields,
        )

    def ran_prefixes(self) -> set[str]:
        return {mc.prefix for mc in self.runs}

    def ran_a_test_leg(self) -> bool:
        return any(mc.test_command for mc in self.runs)


@pytest.fixture(autouse=True)
def _fresh_probe_caches() -> Iterator[None]:
    verify.clear_main_probe_caches()
    yield
    verify.clear_main_probe_caches()


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    return registry_config(list(MODULES.values()), project_root=tmp_path, verify_admission_enabled=False)


def _harness_with_task_files(config: OrchestratorConfig, probe: Path) -> MainProbeHarness:
    harness = MainProbeHarness(config, MAIN_SHA, probe)
    for task_file in TASK_FILES:
        path = probe / task_file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('x = 1\n')
    return harness


@pytest.fixture
def harness(config: OrchestratorConfig, tmp_path: Path) -> MainProbeHarness:
    return _harness_with_task_files(config, tmp_path / 'probe')


def _module_signature(prefix: str, reds: Mapping[str, UnitFailure | None]) -> VerifyResult:
    """The run-wide category and hint ``run_verification`` reports for *prefix* alone."""
    own = {name: failure for name, failure in reds.items() if failure and name.startswith(f'module:{prefix}:')}
    if not own:
        return VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary='All checks passed',
            category='passed',
        )
    category, cause_hint = _run_wide(own)
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='Failures: branch',
        category=category, cause_hint=cause_hint,
    )


def _branch_run_wide(reds: Mapping[str, UnitFailure | None], prefixes: tuple[str, ...]) -> tuple[str, str]:
    """The one category and joined hint a verify of *reds* across *prefixes* reports, built as
    production builds it: per module first, then aggregated across modules in module order."""
    aggregated = verify._aggregate_results([_module_signature(prefix, reds) for prefix in prefixes])
    return aggregated.category, aggregated.cause_hint


def _failing(
    reds: Mapping[str, UnitFailure | None], *, prefixes: tuple[str, ...] = ('A', 'B'), **overrides,
) -> VerifyResult:
    category, cause_hint = _branch_run_wide(reds, prefixes) if any(reds.values()) else ('lint_error', '')
    fields = {
        'passed': False, 'test_output': '', 'lint_output': '', 'type_output': '',
        'summary': 'Failures: branch', 'category': category, 'cause_hint': cause_hint,
        'units': _units(prefixes, reds), **overrides,
    }
    return VerifyResult(**fields)


def _probe(
    config: OrchestratorConfig,
    harness: MainProbeHarness,
    failing: VerifyResult,
    main_side: _LegSide,
    role: Literal['merge', 'task'] = 'task',
) -> tuple[bool, str]:
    with patch.object(verify, 'run_verification', side_effect=main_side.run_verification):
        return asyncio.run(verify.verify_failure_is_preexisting_on_main(
            config.project_root, config, list(MODULES.values()), TASK_FILES, failing,
            harness.git_ops, role=role,
        ))


def _merge_failing(
    reds: Mapping[str, UnitFailure | None], ids: Mapping[str, list[str]] | None = None, *,
    prefixes: tuple[str, ...] = ('A', 'B'),
) -> VerifyResult:
    """A full-breadth merge verify's failure: units, plus junit ids attributed to every module."""
    by_module = {prefix: list((ids or {}).get(prefix, [])) for prefix in prefixes}
    return _failing(
        reds, prefixes=prefixes,
        failing_test_ids=[test_id for module_ids in by_module.values() for test_id in module_ids],
        failing_test_ids_by_module=by_module,
    )


LINT_TYPE_REDS = {
    'lint-only': {'module:A:lint': LINT},
    'type-only': {'module:A:type': TYPE},
    'lint+type, one module': {'module:A:lint': LINT, 'module:A:type': TYPE},
    'lint+type, two modules': {'module:A:lint': LINT, 'module:B:type': TYPE},
}


class TestTaskRole:
    @pytest.mark.parametrize('reds', LINT_TYPE_REDS.values(), ids=LINT_TYPE_REDS.keys())
    def test_main_red_alike_is_inherited(self, config, harness, reds):
        assert _probe(config, harness, _failing(reds), _LegSide(reds)) == (True, MAIN_SHA)

    @pytest.mark.parametrize('reds', LINT_TYPE_REDS.values(), ids=LINT_TYPE_REDS.keys())
    def test_main_green_for_the_unit_is_task_own(self, config, harness, reds):
        assert _probe(config, harness, _failing(reds), _LegSide({})) == (False, '')

    def test_a_lint_only_failure_runs_no_pytest_leg_on_main(self, config, harness):
        reds = {'module:A:lint': LINT}
        main_side = _LegSide(reds)

        _probe(config, harness, _failing(reds), main_side)

        assert main_side.ran_prefixes() == {'A'}
        assert all(mc.test_command is None and mc.type_check_command is None for mc in main_side.runs)
        assert all(mc.lint_command for mc in main_side.runs)

    def test_a_different_normalised_hint_on_main_is_task_own(self, config, harness):
        reds = {'module:A:type': UnitFailure(FailureCategory.TYPE_ERROR, '2 errors, 0 warnings, 0 informations')}

        assert _probe(config, harness, _failing(reds), _LegSide({'module:A:type': TYPE})) == (False, '')

    def test_a_mixed_failure_reproduced_whole_on_main_is_inherited(self, config, harness):
        reds = {'module:A:test': TEST, 'module:A:lint': LINT}
        main_side = _LegSide(reds)

        assert _probe(config, harness, _failing(reds), main_side) == (True, MAIN_SHA)
        assert main_side.ran_a_test_leg()

    def test_a_mixed_failure_whose_lint_leg_is_green_on_main_is_task_own(self, config, harness):
        reds = {'module:A:test': TEST, 'module:A:lint': LINT}
        main_side = _LegSide({'module:A:test': TEST})

        assert _probe(config, harness, _failing(reds), main_side) == (False, '')
        assert main_side.ran_a_test_leg()

    def test_a_probe_environment_category_is_task_own_without_probing(self, config, harness):
        transient = UnitFailure(FailureCategory.ENV_TRANSIENT, 'partially provisioned venv')
        reds = {'module:A:lint': transient}
        main_side = _LegSide(reds)

        assert _probe(config, harness, _failing(reds), main_side) == (False, '')
        assert main_side.runs == []
        assert harness.worktrees == []

    def test_a_red_lint_unit_without_a_failure_takes_the_signature_probe(self, config, harness):
        failing = _failing({'module:A:lint': None}, category='lint_error', cause_hint='Found 1 error.')
        main_side = _LegSide({'module:A:lint': LINT})

        assert _probe(config, harness, failing, main_side) == (True, MAIN_SHA)
        assert main_side.ran_prefixes() == {'A'}
        assert main_side.ran_a_test_leg()

    def test_a_test_only_failure_keeps_the_red_module_signature_probe(self, config, harness):
        reds = {'module:A:test': TEST}
        main_side = _LegSide(reds)

        assert _probe(config, harness, _failing(reds), main_side) == (True, MAIN_SHA)
        assert main_side.ran_prefixes() == {'A'}
        assert main_side.ran_a_test_leg()


SCRIPTS = ModuleConfig(
    prefix='scripts', test_command='pytest scripts/tests', lint_command='ruff check scripts',
    type_check_command='pyright',
)
TEST_ID = 'A/tests/test_a.py::test_x'


@pytest.fixture
def merge_config(tmp_path: Path) -> OrchestratorConfig:
    return registry_config(
        [*MODULES.values(), SCRIPTS], project_root=tmp_path, verify_admission_enabled=False,
        merge_verify_breadth='full',
    )


@pytest.fixture
def merge_harness(merge_config: OrchestratorConfig, tmp_path: Path) -> MainProbeHarness:
    return _harness_with_task_files(merge_config, tmp_path / 'probe')


def _merge_probe(
    config: OrchestratorConfig, harness: MainProbeHarness, failing: VerifyResult, main_side: _LegSide,
) -> tuple[bool, str]:
    return _probe(config, harness, failing, main_side, role='merge')


class _RaisingLegSide(_LegSide):
    """A main side whose every module run raises, so the unit probe on main cannot answer."""

    async def run_verification(self, worktree, config, module_config=None, **kwargs) -> VerifyResult:
        raise RuntimeError('the module run on main was cut off')


class TestAUnitProbeThatCannotAnswer:
    @pytest.mark.defect('review:12427:62f66a42cf8f')
    def test_is_dropped_and_still_reads_false(self, merge_config, merge_harness):
        reds = {'module:A:lint': LINT}
        failing = _merge_failing(reds)
        main_side = _RaisingLegSide(reds)

        async def ask() -> MainProbeVerdict:
            return await verify.main_probe_verdict(
                merge_config.project_root, merge_config, list(MODULES.values()), TASK_FILES, failing,
                merge_harness.git_ops, role='merge',
            )

        with patch.object(verify, 'run_verification', side_effect=main_side.run_verification):
            verdict = asyncio.run(ask())

        assert verdict.answer is MainProbeAnswer.DROPPED
        assert verdict.main_sha == ''
        assert _merge_probe(merge_config, merge_harness, failing, main_side) == (False, '')


class TestMergeRole:
    @pytest.mark.parametrize('reds', LINT_TYPE_REDS.values(), ids=LINT_TYPE_REDS.keys())
    def test_main_red_alike_is_inherited(self, merge_config, merge_harness, reds):
        assert _merge_probe(merge_config, merge_harness, _merge_failing(reds), _LegSide(reds)) == (True, MAIN_SHA)

    @pytest.mark.parametrize('reds', LINT_TYPE_REDS.values(), ids=LINT_TYPE_REDS.keys())
    def test_main_green_for_the_unit_is_task_own(self, merge_config, merge_harness, reds):
        assert _merge_probe(merge_config, merge_harness, _merge_failing(reds), _LegSide({})) == (False, '')

    def test_main_runs_the_registered_command_of_the_red_leg_only(self, merge_config, merge_harness):
        reds = {'module:A:lint': LINT}
        main_side = _LegSide(reds)

        _merge_probe(merge_config, merge_harness, _merge_failing(reds), main_side)

        assert main_side.runs == [ModuleConfig(prefix='A', lint_command=MODULES['A'].lint_command)]

    def test_the_2026_11_02_scripts_type_break_is_inherited(self, merge_config, merge_harness):
        pyright = UnitFailure(FailureCategory.TYPE_ERROR, '1 error, 0 warnings, 0 informations')
        reds = {'module:scripts:type': pyright}
        failing = _merge_failing(reds, prefixes=('A', 'B', 'scripts'))
        main_side = _LegSide(reds)

        assert _merge_probe(merge_config, merge_harness, failing, main_side) == (True, MAIN_SHA)
        assert main_side.runs == [ModuleConfig(prefix='scripts', type_check_command='pyright')]

    def test_preexisting_ids_and_a_lint_unit_red_alike_on_main_are_inherited(self, merge_config, merge_harness):
        reds = {'module:A:test': TEST, 'module:A:lint': LINT}
        main_side = _LegSide(reds, ids={'A': [TEST_ID]})

        verdict = _merge_probe(merge_config, merge_harness, _merge_failing(reds, {'A': [TEST_ID]}), main_side)

        assert verdict == (True, MAIN_SHA)

    def test_preexisting_ids_do_not_excuse_a_lint_unit_green_on_main(self, merge_config, merge_harness):
        reds = {'module:A:test': TEST, 'module:A:lint': LINT}
        main_side = _LegSide({'module:A:test': TEST}, ids={'A': [TEST_ID]})

        verdict = _merge_probe(merge_config, merge_harness, _merge_failing(reds, {'A': [TEST_ID]}), main_side)

        assert verdict == (False, '')

    def test_an_attributable_new_id_blames_the_branch_without_a_unit_probe(self, merge_config, merge_harness):
        reds = {'module:A:test': TEST, 'module:A:lint': LINT}
        main_side = _LegSide({'module:A:lint': LINT}, ids={'A': []})

        verdict = _merge_probe(merge_config, merge_harness, _merge_failing(reds, {'A': [TEST_ID]}), main_side)

        assert verdict == (False, '')
        assert main_side.runs == [MODULES['A']]

    def test_a_red_test_leg_holding_no_id_takes_the_signature_probe(self, merge_config, merge_harness):
        reds = {'module:A:test': TEST, 'module:A:lint': LINT}
        main_side = _LegSide(reds)

        assert _merge_probe(merge_config, merge_harness, _merge_failing(reds), main_side) == (True, MAIN_SHA)
        assert main_side.ran_a_test_leg()

    @pytest.mark.parametrize(
        'lint_red', [{'module:B:lint': LINT}, {'module:A:lint': LINT}, {}],
        ids=['with a lint red in B', 'with a lint red in A', 'control'],
    )
    def test_an_attributable_new_id_blames_the_branch_beside_a_red_test_leg_holding_no_id(
        self, merge_config, merge_harness, lint_red,
    ):
        inherited, new = 'A/tests/test_a.py::test_y', 'A/tests/test_z.py::test_x'
        reds = {
            'module:A:test': UnitFailure(FailureCategory.UNKNOWN_TEST_FAILURE, f'FAILED {inherited} - AssertionError'),
            'module:B:test': UnitFailure(FailureCategory.UNKNOWN_TEST_FAILURE, 'ERROR collecting b/tests/test_b.py'),
            **lint_red,
        }
        main_side = _LegSide(dict(reds), ids={'A': [inherited], 'B': []})

        verdict = _merge_probe(merge_config, merge_harness, _merge_failing(reds, {'A': [inherited, new]}), main_side)

        assert verdict == (False, '')
