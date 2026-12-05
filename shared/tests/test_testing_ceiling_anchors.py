"""Contract of shared/src/shared/testing_ceiling_anchors.py."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

import shared.testing_ceiling_anchors as anchors_module
import shared.whole_tree_guard_family as family_module
from shared.testing_ceiling_anchors import (
    MAGICMOCK_REPO_SCAN_TEST_TIMEOUT,
    WHOLE_TREE_SCAN_TEST_TIMEOUT,
    WHOLE_TREE_SCAN_TIMEOUT_NAME,
    CeilingAnchor,
    Population,
    PopulationKind,
    evidence_floor_secs,
    longest_spelled_ceiling,
    min_leg_budget_for_ceiling,
    registered_anchors,
    required_ceiling_secs,
)
from shared.testing_timeout_headroom import UNDER_LOAD_HEADROOM_FACTOR
from shared.testing_timeout_markers import SiteKind, TimeoutSite

_SHARED_PYPROJECT = Path(__file__).resolve().parent.parent / 'pyproject.toml'


def _site(spelling: str, constant: str | None) -> TimeoutSite:
    return TimeoutSite('test_a', SiteKind.DECORATOR, None, 1, spelling, constant)


def _anchor(*, ceiling_secs: float = 600, measured_worst_secs: float = 50.0) -> CeilingAnchor:
    return CeilingAnchor(
        anchor_id='some_anchor',
        ceiling_secs=ceiling_secs,
        measured_worst_secs=measured_worst_secs,
        population=Population(PopulationKind.UNMARKED),
        provenance='pkg/tests/test_x.py::SOME_ANCHOR',
    )


@pytest.mark.parametrize(
    ('worst', 'ceiling'),
    [(148.65, 1200), (550.75, 4440), (61.52, 540), (45.48, 420)],
)
def test_required_ceiling_is_the_worst_times_the_factor_rounded_up_to_a_minute(
    worst: float, ceiling: int
) -> None:
    assert required_ceiling_secs(worst) == ceiling


def test_a_spelled_through_population_admits_only_a_closest_site_naming_its_constant() -> None:
    population = Population(PopulationKind.SPELLED_THROUGH, constant='X')

    assert population.admits(_site('X', 'X'))
    assert population.admits(_site('module.X', 'X'))
    assert not population.admits(_site('Y', 'Y'))
    assert not population.admits(_site('300', None))
    assert not population.admits(_site('', None))
    assert not population.admits(None)


def test_the_unmarked_population_admits_no_mark_and_an_argumentless_mark_only() -> None:
    population = Population(PopulationKind.UNMARKED)

    assert population.admits(None)
    assert population.admits(_site('', None))
    assert not population.admits(_site('300', None))
    assert not population.admits(_site('X', 'X'))


def test_a_spelled_through_population_without_a_constant_is_refused() -> None:
    with pytest.raises(ValueError, match=r'spelled_through.*names the constant.*None'):
        Population(PopulationKind.SPELLED_THROUGH)


def test_an_unmarked_population_naming_a_constant_is_refused() -> None:
    with pytest.raises(ValueError, match=r'unmarked.*names no constant.*X'):
        Population(PopulationKind.UNMARKED, constant='X')


@pytest.mark.parametrize('value', [0, -1.5])
def test_an_anchor_with_a_non_positive_ceiling_is_refused(value: float) -> None:
    with pytest.raises(ValueError, match=rf'positive.*ceiling_secs={value}'):
        _anchor(ceiling_secs=value)


@pytest.mark.parametrize('value', [0, -1.5])
def test_an_anchor_with_a_non_positive_recorded_worst_is_refused(value: float) -> None:
    with pytest.raises(ValueError, match=rf'positive.*measured_worst_secs={value}'):
        _anchor(measured_worst_secs=value)


def test_the_admissible_worst_is_the_ceiling_over_the_headroom_factor() -> None:
    assert _anchor(ceiling_secs=600).admissible_worst_secs == 600 / UNDER_LOAD_HEADROOM_FACTOR


def _by_id() -> dict[str, CeilingAnchor]:
    return {anchor.anchor_id: anchor for anchor in registered_anchors()}


def test_registered_anchor_ids_are_unique() -> None:
    ids = [anchor.anchor_id for anchor in registered_anchors()]

    assert len(ids) == len(set(ids)), ids


_ANCHORS_MODULE = 'shared/src/shared/testing_ceiling_anchors.py'


def test_the_sweep_ceiling_and_its_spelling_live_with_the_measured_ceilings() -> None:
    moved = {'WHOLE_TREE_SCAN_TEST_TIMEOUT', 'WHOLE_TREE_SCAN_TIMEOUT_NAME'}

    assert moved | {'WHOLE_TREE_SCAN_MEASURED_WORST_SECS'} <= set(anchors_module.__all__)
    assert not (moved | {'min_leg_budget_for_family', 'module_level_timeout_arguments'}) & set(
        vars(family_module)
    )


def test_the_whole_tree_scan_anchor_reads_the_sweep_ceiling_and_its_spelling() -> None:
    anchor = _by_id()['whole_tree_scan']

    assert anchor.ceiling_secs == WHOLE_TREE_SCAN_TEST_TIMEOUT
    assert anchor.population == Population(
        PopulationKind.SPELLED_THROUGH, constant=WHOLE_TREE_SCAN_TIMEOUT_NAME
    )
    assert anchor.provenance == f'{_ANCHORS_MODULE}::WHOLE_TREE_SCAN_MEASURED_WORST_SECS'


def test_the_bare_magicmock_anchor_is_spelled_through_its_own_ceiling() -> None:
    anchor = _by_id()['bare_magicmock_repo_scan']

    assert anchor.ceiling_secs == MAGICMOCK_REPO_SCAN_TEST_TIMEOUT
    assert anchor.population == Population(
        PopulationKind.SPELLED_THROUGH, constant='MAGICMOCK_REPO_SCAN_TEST_TIMEOUT'
    )


def test_the_ini_default_anchor_bounds_unmarked_tests_at_the_ini_timeout() -> None:
    ini_timeout = tomllib.loads(_SHARED_PYPROJECT.read_text(encoding='utf-8'))['tool']['pytest'][
        'ini_options'
    ]['timeout']
    anchor = _by_id()['ini_default']

    assert anchor.ceiling_secs == ini_timeout
    assert anchor.population == Population(PopulationKind.UNMARKED)


@pytest.mark.parametrize('anchor', registered_anchors(), ids=lambda anchor: anchor.anchor_id)
def test_every_recorded_anchor_still_justifies_its_ceiling(anchor: CeilingAnchor) -> None:
    assert required_ceiling_secs(anchor.measured_worst_secs) <= anchor.ceiling_secs, (
        f'{anchor.anchor_id}: the recorded worst {anchor.measured_worst_secs}s '
        f'({anchor.provenance}) x {UNDER_LOAD_HEADROOM_FACTOR} needs a ceiling of '
        f'{required_ceiling_secs(anchor.measured_worst_secs)}s, above the '
        f'{anchor.ceiling_secs}s in force.'
    )


@pytest.mark.parametrize(
    ('anchors', 'floor'),
    [
        ((_anchor(ceiling_secs=800, measured_worst_secs=30.0), _anchor(ceiling_secs=600, measured_worst_secs=50.0)), 30.0),
        ((_anchor(ceiling_secs=160, measured_worst_secs=50.0), _anchor(ceiling_secs=800, measured_worst_secs=30.0)), 20.0),
    ],
    ids=['a-recorded-worst', 'an-admissible-worst'],
)
def test_the_evidence_floor_is_the_least_recorded_or_admissible_worst_of_any_anchor(
    anchors: tuple[CeilingAnchor, ...], floor: float
) -> None:
    assert evidence_floor_secs(anchors) == floor


def test_the_evidence_floor_of_no_anchors_is_refused() -> None:
    with pytest.raises(ValueError, match='empty anchor set'):
        evidence_floor_secs(())


def _ini_default_secs() -> float:
    return float(
        tomllib.loads(_SHARED_PYPROJECT.read_text(encoding='utf-8'))['tool']['pytest']['ini_options']['timeout']
    )


def test_every_sweep_ceiling_is_at_least_the_ini_default() -> None:
    ini_default = _ini_default_secs()
    short = {
        anchor.anchor_id: anchor.ceiling_secs
        for anchor in registered_anchors()
        if anchor.population.kind is PopulationKind.SPELLED_THROUGH and anchor.ceiling_secs < ini_default
    }

    assert short == {}, f'a ceiling below the {ini_default}s ini default narrows instead of widening: {short}'


@pytest.mark.parametrize(
    ('worst', 'ceiling', 'budget'),
    [
        (299.99, 1200, 1500),
        (300.0, 1200, 1500),
        (300.01, 1200, 1600),
        (7033.84, 300, 7400),
        (0.0, 1200, 1200),
    ],
)
def test_the_leg_floor_is_the_next_whole_hundred_past_a_late_hang_reaching_the_ceiling(
    worst: float, ceiling: float, budget: int
) -> None:
    floor = min_leg_budget_for_ceiling(worst, ceiling)

    assert floor == budget
    assert isinstance(floor, int)


_MODULE_SWEEP = (
    'import pytest\n'
    'from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT\n'
    'pytestmark = pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)\n'
)
_FUNCTION_SWEEP = (
    'import pytest\n'
    'import shared.testing_ceiling_anchors as anchors\n'
    '@pytest.mark.timeout(anchors.WHOLE_TREE_SCAN_TEST_TIMEOUT)\n'
    'def test_a():\n'
    '    pass\n'
)
_CLASS_REPO_SCAN = (
    'import pytest\n'
    'from shared.testing_ceiling_anchors import MAGICMOCK_REPO_SCAN_TEST_TIMEOUT\n'
    '@pytest.mark.timeout(MAGICMOCK_REPO_SCAN_TEST_TIMEOUT)\n'
    'class TestScan:\n'
    '    def test_a(self):\n'
    '        pass\n'
)


def _anchor_spelled_through(constant: str) -> CeilingAnchor:
    return next(anchor for anchor in registered_anchors() if anchor.population.constant == constant)


@pytest.mark.parametrize(
    ('sources', 'constants'),
    [
        pytest.param((_MODULE_SWEEP,), {'WHOLE_TREE_SCAN_TEST_TIMEOUT'}, id='module-level'),
        pytest.param((_FUNCTION_SWEEP,), {'WHOLE_TREE_SCAN_TEST_TIMEOUT'}, id='function-level-dotted'),
        pytest.param((_CLASS_REPO_SCAN,), {'MAGICMOCK_REPO_SCAN_TEST_TIMEOUT'}, id='class-level'),
        pytest.param(
            (_CLASS_REPO_SCAN, _FUNCTION_SWEEP),
            {'WHOLE_TREE_SCAN_TEST_TIMEOUT', 'MAGICMOCK_REPO_SCAN_TEST_TIMEOUT'},
            id='the-larger-of-two',
        ),
        pytest.param(
            (None, 'def f(:\n', _CLASS_REPO_SCAN),
            {'MAGICMOCK_REPO_SCAN_TEST_TIMEOUT'},
            id='skips-absent-and-unparseable-sources',
        ),
    ],
)
def test_the_longest_spelled_ceiling_is_the_largest_registered_anchor_any_site_spells(
    sources: tuple[str | None, ...], constants: set[str]
) -> None:
    expected = max((_anchor_spelled_through(constant) for constant in constants), key=lambda a: a.ceiling_secs)

    assert longest_spelled_ceiling(sources) == expected


@pytest.mark.parametrize(
    'sources',
    [
        pytest.param((), id='no-sources'),
        pytest.param((None, 'def f(:\n'), id='absent-and-unparseable'),
        pytest.param(('import pytest\npytestmark = pytest.mark.timeout(1200)\n',), id='a-literal'),
        pytest.param(
            (
                'import pytest\n'
                '@pytest.mark.timeout(DEEP_GATE_SCENE_TEST_TIMEOUT)\n'
                'def test_a():\n'
                '    pass\n',
            ),
            id='an-unregistered-constant',
        ),
        pytest.param(('def test_a():\n    pass\n',), id='no-timeout-mark'),
    ],
)
def test_sources_spelling_no_registered_ceiling_hold_none(sources: tuple[str | None, ...]) -> None:
    assert longest_spelled_ceiling(sources) is None


def test_the_leg_floor_never_shrinks_as_the_worst_green_run_or_the_ceiling_grows() -> None:
    worsts = [0.0, 296.88, 397.47, 930.59, 1695.08, 4626.17]
    ceilings = [300, 1200, 1440]

    for ceiling in ceilings:
        floors = [min_leg_budget_for_ceiling(worst, ceiling) for worst in worsts]
        assert floors == sorted(floors)
    for worst in worsts:
        floors = [min_leg_budget_for_ceiling(worst, ceiling) for ceiling in ceilings]
        assert floors == sorted(floors)
