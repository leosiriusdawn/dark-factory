"""scripts/cost_class_growth.py: what grew, per verify module x cost class, between two baselines."""
from __future__ import annotations

from types import MappingProxyType

import cost_class_growth as ccg
import pytest
from cost_class_baseline import CellTotal, PassCost, Snapshot

from df_pytest_cost_class import CostClass

SMALL, MEDIUM, LARGE, HOST = CostClass.SMALL, CostClass.MEDIUM, CostClass.LARGE, CostClass.HOST
ZERO = CellTotal(tests=0, case_seconds=0.0, top=())
PREVIOUS_SHA, CURRENT_SHA = 'a' * 40, 'b' * 40


def _cell(tests: int, seconds: float, *top: str) -> CellTotal:
    return CellTotal(
        tests=tests, case_seconds=seconds,
        top=tuple(PassCost(test=name, case_seconds=1.0, runs=1, total_s=1.0) for name in top),
    )


def _snapshot(measured_on: str, sha: str, cells: dict[str, dict[CostClass, CellTotal]]) -> Snapshot:
    return Snapshot(
        measured_on=measured_on, measured_tree_sha=sha, first=None, last=None,
        cells=MappingProxyType({
            module: MappingProxyType({cost_class: classes.get(cost_class, ZERO) for cost_class in CostClass})
            for module, classes in cells.items()
        }),
    )


def _previous(cells: dict[str, dict[CostClass, CellTotal]]) -> Snapshot:
    return _snapshot('2026-12-05', PREVIOUS_SHA, cells)


def _current(cells: dict[str, dict[CostClass, CellTotal]]) -> Snapshot:
    return _snapshot('2026-12-12', CURRENT_SHA, cells)


def _by_cell(growths: tuple[ccg.CellGrowth, ...]) -> dict[tuple[str, CostClass], ccg.CellGrowth]:
    return {(growth.module, growth.cost_class): growth for growth in growths}


class TestGrowth:
    def test_one_growth_per_current_module_x_class_in_order(self):
        previous = _previous({'orchestrator': {SMALL: _cell(3, 10.0)}, 'gone': {SMALL: _cell(1, 1.0)}})
        current = _current({'orchestrator': {SMALL: _cell(4, 12.0)}, 'sampler': {MEDIUM: _cell(1, 2.0)}})
        growths = ccg.growth(previous, current)
        assert [(growth.module, growth.cost_class) for growth in growths] == [
            (module, cost_class) for module in ('orchestrator', 'sampler') for cost_class in CostClass
        ]

    def test_before_and_after_are_the_two_cells_and_the_deltas_their_difference(self):
        before, after = _cell(3, 10.0, 'a'), _cell(5, 12.5, 'b')
        growths = _by_cell(ccg.growth(
            _previous({'orchestrator': {SMALL: before}}), _current({'orchestrator': {SMALL: after}}),
        ))
        small = growths['orchestrator', SMALL]
        assert (small.before, small.after) == (before, after)
        assert (small.delta_tests, small.delta_s) == (2, 2.5)
        assert small.share == pytest.approx(0.25)

    def test_a_class_or_module_absent_from_the_previous_baseline_starts_from_a_zero_cell(self):
        growths = _by_cell(ccg.growth(
            _previous({'orchestrator': {SMALL: _cell(3, 10.0)}}),
            _current({'orchestrator': {SMALL: _cell(3, 10.0), HOST: _cell(1, 7.0)}, 'sampler': {SMALL: _cell(2, 4.0)}}),
        ))
        assert growths['orchestrator', HOST].before == ZERO
        assert growths['sampler', SMALL].before == ZERO
        assert (growths['orchestrator', HOST].delta_tests, growths['orchestrator', HOST].delta_s) == (1, 7.0)

    def test_growth_from_zero_has_no_share(self):
        growths = _by_cell(ccg.growth(
            _previous({'orchestrator': {SMALL: _cell(3, 10.0)}}),
            _current({'orchestrator': {SMALL: _cell(3, 10.0), LARGE: _cell(1, 90.0)}}),
        ))
        assert growths['orchestrator', LARGE].share is None


class TestCompared:
    def test_a_module_timed_in_the_previous_baseline_is_compared(self):
        growths = ccg.growth(
            _previous({'orchestrator': {SMALL: _cell(3, 10.0)}}), _current({'orchestrator': {SMALL: _cell(3, 10.0)}}),
        )
        assert all(growth.compared for growth in growths)

    @pytest.mark.parametrize('previous_cells', [{}, {'sampler': {}}], ids=['absent', 'untimed'])
    def test_a_module_with_no_timed_test_before_is_not_compared_and_never_notable(self, previous_cells):
        growths = ccg.growth(_previous(previous_cells), _current({'sampler': {MEDIUM: _cell(40, 5000.0)}}))
        assert not any(growth.compared for growth in growths)
        assert not any(growth.notable for growth in growths)


class TestNotable:
    def test_the_thresholds(self):
        assert (ccg.GROWTH_FLOOR_S, ccg.GROWTH_SHARE) == (60.0, 0.10)

    @pytest.mark.parametrize(('before_s', 'after_s', 'notable'), [
        (100.0, 159.9, False),
        (100.0, 160.0, True),
        (1000.0, 1060.0, False),
        (1000.0, 1100.0, True),
        (0.0, 60.0, True),
        (0.0, 59.9, False),
        (1000.0, 500.0, False),
    ], ids=['under-floor', 'at-floor', 'under-share', 'at-share', 'from-zero', 'from-zero-under-floor', 'shrank'])
    def test_a_cell_is_notable_at_the_floor_and_the_share(self, before_s, after_s, notable):
        before = {SMALL: _cell(1, 1.0), MEDIUM: _cell(10, before_s) if before_s else ZERO}
        growths = _by_cell(ccg.growth(
            _previous({'orchestrator': before}),
            _current({'orchestrator': {SMALL: _cell(1, 1.0), MEDIUM: _cell(10, after_s)}}),
        ))
        assert growths['orchestrator', MEDIUM].notable is notable


def _rows(text: str) -> dict[tuple[str, str], list[str]]:
    """The growth table's body rows, keyed by (module, class)."""
    lines = [line for line in text.splitlines() if line.startswith('|')][2:]
    cells = [[cell.strip() for cell in line.strip().strip('|').split('|')] for line in lines]
    return {(row[0], row[1]): row[2:] for row in cells}


class TestRenderGrowth:
    @pytest.fixture
    def rendered(self) -> str:
        previous = _previous({'orchestrator': {SMALL: _cell(10, 100.0), MEDIUM: _cell(5, 1000.0)}})
        current = _current({
            'orchestrator': {SMALL: _cell(12, 160.0), MEDIUM: _cell(5, 1010.0), LARGE: _cell(1, 61.0)},
            'sampler': {SMALL: _cell(2, 3.0)},
        })
        return ccg.render_growth(previous, current, ccg.growth(previous, current))

    def test_a_titled_section_naming_both_baselines(self, rendered):
        assert ccg.GROWTH_TITLE == '## Since the previous baseline'
        assert rendered.startswith(ccg.GROWTH_TITLE)
        assert '2026-12-05' in rendered and PREVIOUS_SHA in rendered
        assert '2026-12-12' in rendered and CURRENT_SHA in rendered

    def test_a_given_title_heads_the_section(self):
        previous = _previous({'orchestrator': {SMALL: _cell(10, 100.0)}})
        current = _current({'orchestrator': {SMALL: _cell(12, 160.0)}})
        rendered = ccg.render_growth(previous, current, ccg.growth(previous, current), title='## X')
        assert rendered.startswith('## X\n')

    def test_one_row_per_module_x_class(self, rendered):
        assert list(_rows(rendered)) == [
            (module, cost_class.label) for module in ('orchestrator', 'sampler') for cost_class in CostClass
        ]

    def test_a_row_shows_before_after_and_delta_of_tests_and_seconds(self, rendered):
        assert _rows(rendered)['orchestrator', 'small'] == ['10 → 12 (+2)', '100.0 → 160.0 (+60.0, +60.0%)', 'notable']
        assert _rows(rendered)['orchestrator', 'medium'] == ['5 → 5 (+0)', '1000.0 → 1010.0 (+10.0, +1.0%)', '']

    def test_growth_from_zero_has_no_percent(self, rendered):
        assert _rows(rendered)['orchestrator', 'large'] == ['0 → 1 (+1)', '0.0 → 61.0 (+61.0, —)', 'notable']

    def test_a_not_compared_module_is_marked_on_every_row(self, rendered):
        rows = _rows(rendered)
        assert {rows['sampler', cost_class.label][-1] for cost_class in CostClass} == {'not compared'}
