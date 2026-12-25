"""What observing costs: each observed pass's CPU against the nearest plain pass's, module by module (PRD A7 leaf R3).

Every CPU figure is one the fixture wrote into the store; nothing is timed.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
from _stage1_figures_fixtures import observed_pass_at, plain_pass_at
from _stage1_report_fixtures import STARTED, PassSpec, audit_pass, observed_test

from orchestrator.verify_cache.observation_store import CpuTimes, ObservationStore, StoredPass
from orchestrator.verify_cache.stage1.observing_cost import (
    LOWER_BOUND,
    OBSERVING_COST_HEADING,
    ModuleCost,
    ObservingCostFigure,
    observing_cost,
    observing_cost_lines,
)
from orchestrator.verify_cache.stage1_states import (
    STATE_TEXT,
    InputUnreadable,
    SectionState,
    Unproduced,
)

pytestmark = pytest.mark.medium

HEAD = 'b' * 40
DAY = timedelta(days=1)
TEST = observed_test('tests/test_t.py::test_t')


def _observed(
    store: ObservationStore, at: timedelta, cpu: dict[str, CpuTimes], incomplete: frozenset[str] = frozenset(),
) -> Path:
    spec = PassSpec(observations={module: [TEST] for module in cpu}, cpu=cpu, incomplete=incomplete)
    return observed_pass_at(store, spec, HEAD, STARTED + at)


def _observed_passes(store: ObservationStore) -> tuple[StoredPass, ...]:
    return tuple(stored for stored in store.passes() if stored.record.observation is not None)


def _cost(store: ObservationStore) -> ObservingCostFigure:
    figure = observing_cost(_observed_passes(store), store)
    assert isinstance(figure, ObservingCostFigure), figure
    return figure


class TestNoProducer:
    def test_without_an_observed_pass_the_figure_is_unproduced(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        plain_pass_at(store, HEAD, STARTED, ['alpha'])

        assert isinstance(observing_cost((), store), Unproduced)

    def test_without_a_plain_pass_of_observe_run_it_is_unproduced_and_prints_no_figure(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        _observed(store, timedelta(0), {'alpha': CpuTimes(3.0, 1.0)})
        audit_pass(store, STARTED + DAY)

        figure = observing_cost(_observed_passes(store), store)

        assert isinstance(figure, Unproduced)
        lines = list(observing_cost_lines(figure))
        assert lines[0] == OBSERVING_COST_HEADING
        assert lines[1].startswith(f'  {STATE_TEXT[SectionState.NO_PRODUCER]}')
        assert not [line for line in lines if 'pooled' in line or LOWER_BOUND in line]


    def test_with_no_module_completed_in_both_passes_of_any_pair_it_is_unproduced_not_unreadable(
        self, tmp_path: Path,
    ) -> None:
        store = ObservationStore(tmp_path / 'store')
        plain_pass_at(store, HEAD, STARTED, ['alpha'])
        _observed(store, DAY, {'beta': CpuTimes(2.0, 0.0)})

        figure = observing_cost(_observed_passes(store), store)

        assert figure == Unproduced('an observed pass and its nearest plain pass with a module completed in both')
        lines = list(observing_cost_lines(figure))
        assert lines[1].startswith(f'  {STATE_TEXT[SectionState.NO_PRODUCER]}')
        assert not [line for line in lines if STATE_TEXT[SectionState.INPUT_UNREADABLE] in line]


class TestOnePair:
    def test_each_module_completed_in_both_compares_user_and_system_cpu(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        _observed(
            store, timedelta(0),
            {'alpha': CpuTimes(3.0, 1.0), 'beta': CpuTimes(9.0, 0.0), 'gamma': CpuTimes(5.0, 0.0)},
            incomplete=frozenset({'gamma'}),
        )
        plain_pass_at(
            store, HEAD, STARTED + DAY, ['alpha', 'beta', 'gamma', 'delta'],
            cpu={'alpha': CpuTimes(1.5, 0.5), 'beta': CpuTimes(2.0, 1.0), 'gamma': CpuTimes(1.0, 0.0)},
        )

        figure = _cost(store)

        assert figure.modules == {'alpha': ModuleCost(1, 4.0, 2.0), 'beta': ModuleCost(1, 9.0, 3.0)}
        assert figure.modules['alpha'].ratio == pytest.approx(2.0)
        assert figure.pooled == ModuleCost(1, 13.0, 5.0)
        assert figure.pooled.ratio == pytest.approx(13.0 / 5.0)
        assert (figure.pairs, figure.largest_gap_days) == (1, pytest.approx(1.0))

    def test_a_module_not_completed_in_the_plain_pass_is_left_out(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        _observed(store, timedelta(0), {'alpha': CpuTimes(3.0, 1.0), 'beta': CpuTimes(9.0, 0.0)})
        plain_pass_at(store, HEAD, STARTED + DAY, ['alpha', 'beta', 'gamma'], incomplete=frozenset({'beta'}))

        assert set(_cost(store).modules) == {'alpha'}


class TestNearestPlainPass:
    def test_each_observed_pass_is_paired_with_the_plain_pass_nearest_its_start(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        plain_pass_at(store, HEAD, STARTED, ['alpha'], cpu={'alpha': CpuTimes(1.0, 0.0)})
        plain_pass_at(store, HEAD, STARTED + 10 * DAY, ['alpha'], cpu={'alpha': CpuTimes(4.0, 0.0)})
        _observed(store, 2 * DAY, {'alpha': CpuTimes(3.0, 0.0)})
        _observed(store, 7 * DAY, {'alpha': CpuTimes(8.0, 0.0)})

        figure = _cost(store)

        assert figure.modules == {'alpha': ModuleCost(2, 11.0, 5.0)}
        assert (figure.pairs, figure.largest_gap_days) == (2, pytest.approx(3.0))

    def test_an_observed_pass_with_no_module_in_common_is_not_a_pair(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        plain_pass_at(store, HEAD, STARTED, ['alpha'])
        _observed(store, DAY, {'alpha': CpuTimes(2.0, 0.0)})
        _observed(store, 5 * DAY, {'beta': CpuTimes(2.0, 0.0)})

        assert (_cost(store).pairs, _cost(store).largest_gap_days) == (1, pytest.approx(1.0))


class TestUnreadable:
    def test_a_malformed_pass_record_leaves_the_figure_unreadable_naming_the_file(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        _observed(store, timedelta(0), {'alpha': CpuTimes(3.0, 0.0)})
        observed = _observed_passes(store)
        broken = plain_pass_at(store, HEAD, STARTED + DAY, ['alpha'])
        record_file = broken / 'pass.json'
        assert record_file.is_file()
        record_file.write_text('{"not": "a pass record"}')

        figure = observing_cost(observed, store)

        assert isinstance(figure, InputUnreadable)
        assert str(record_file) in figure.error


class TestLines:
    def test_the_measured_lines_carry_the_pairs_the_largest_gap_and_the_lower_bound(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        _observed(store, timedelta(0), {'alpha': CpuTimes(3.0, 1.0)})
        plain_pass_at(store, HEAD, STARTED + 2 * DAY, ['alpha'], cpu={'alpha': CpuTimes(1.5, 0.5)})

        lines = list(observing_cost_lines(_cost(store)))

        assert lines[0] == OBSERVING_COST_HEADING
        body = '\n'.join(lines[1:])
        assert '1 pair' in body
        assert '2.0 days' in body
        assert 'alpha' in body
        assert LOWER_BOUND in body
