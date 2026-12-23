"""The pinned tier inside the scheduler: which tasks a pin reaches, and the dispatch rank (task 9939).

plans/priority-at-later-gates-prd.md D6/D7: a pin reaches every unfinished
prerequisite of the pinned task, direct or not, the smallest pin order wins,
and the dispatch scan sorts the pinned tier first by pin order, then by score.
"""
from __future__ import annotations

import logging

import pytest
from shared.task_priorities import PINNED

from orchestrator.id_tie_break import id_tie_break
from orchestrator.pinned_tier import PinReach, combined_tiers, dispatch_rank, pin_reach


def _task(tid: str, *deps: str, status: str = 'pending') -> dict:
    return {'id': tid, 'status': status, 'dependencies': list(deps)}


def _reach(tasks: list[dict], own: dict[str, int], **statuses: str) -> PinReach:
    """The reach over *tasks*; *statuses* overrides a task's status in the status map."""
    tasks_by_id = {str(t['id']): t for t in tasks}
    status_map = {tid: str(t['status']) for tid, t in tasks_by_id.items()}
    status_map.update(statuses)
    return pin_reach(tasks_by_id, _dependents(tasks), status_map, own)


def _dependents(tasks: list[dict]) -> dict[str, set[str]]:
    """Each task's dependents: the reverse of every task's ``dependencies``."""
    rev: dict[str, set[str]] = {}
    for task in tasks:
        for dep in task['dependencies']:
            rev.setdefault(dep, set()).add(task['id'])
    return rev


class TestPinReach:
    def test_a_pinned_task_has_its_own_order_and_an_unreached_task_has_none(self) -> None:
        reach = _reach([_task('B'), _task('X')], {'B': 4})
        assert reach.orders == {'B': 4}
        assert 'X' not in reach.orders

    def test_an_unfinished_prerequisite_takes_its_dependents_order(self) -> None:
        reach = _reach([_task('A'), _task('B', 'A')], {'B': 2})
        assert reach.orders == {'A': 2, 'B': 2}

    def test_the_pin_reaches_prerequisites_transitively(self) -> None:
        reach = _reach([_task('A'), _task('B', 'A'), _task('C', 'B')], {'C': 3})
        assert reach.orders == {'A': 3, 'B': 3, 'C': 3}

    def test_the_smallest_order_among_dependents_wins(self) -> None:
        reach = _reach([_task('A'), _task('B', 'A'), _task('C', 'A')], {'B': 4, 'C': 1})
        assert reach.orders['A'] == 1

    def test_a_dependents_smaller_order_beats_the_tasks_own_pin(self) -> None:
        reach = _reach([_task('X'), _task('Y', 'X')], {'X': 5, 'Y': 2})
        assert reach.orders['X'] == 2

    def test_a_tasks_own_smaller_pin_beats_a_dependents_order(self) -> None:
        reach = _reach([_task('X'), _task('Y', 'X')], {'X': 1, 'Y': 2})
        assert reach.orders['X'] == 1

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    def test_a_finished_dependent_passes_nothing(self, status: str) -> None:
        reach = _reach([_task('A'), _task('B', 'A', status=status)], {'B': 2})
        assert 'A' not in reach.orders

    @pytest.mark.parametrize('status', ['pending', 'blocked', 'in-progress'])
    def test_an_unfinished_dependent_passes_its_order(self, status: str) -> None:
        reach = _reach([_task('A'), _task('B', 'A', status=status)], {'B': 2})
        assert reach.orders['A'] == 2

    def test_a_dependent_absent_from_the_status_map_passes_its_order(self) -> None:
        tasks = [_task('A'), _task('B', 'A')]
        tasks_by_id = {str(t['id']): t for t in tasks}
        reach = pin_reach(tasks_by_id, _dependents(tasks), {'A': 'pending'}, {'B': 2})
        assert reach.orders['A'] == 2

    def test_a_dependency_cycle_terminates_and_keeps_each_own_pin(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        tasks = [_task('A', 'C'), _task('B', 'A'), _task('C', 'B')]
        with caplog.at_level(logging.WARNING):
            reach = _reach(tasks, {'A': 7, 'B': 3})
        assert reach.orders['A'] <= 7
        assert reach.orders['B'] <= 3
        assert 'C' in reach.orders
        assert any('cycle' in r.getMessage() for r in caplog.records if r.levelno == logging.WARNING)

    def test_a_self_dependency_terminates(self) -> None:
        reach = _reach([_task('A', 'A')], {'A': 4})
        assert reach.orders == {'A': 4}

    def test_the_reach_does_not_alias_its_inputs(self) -> None:
        own = {'B': 2}
        reach = _reach([_task('A'), _task('B', 'A')], own)
        own['B'] = 9
        assert reach.own == {'B': 2}
        assert reach.orders['A'] == 2


class TestInherited:
    def test_a_prerequisite_inherits_its_dependents_order(self) -> None:
        reach = _reach([_task('A'), _task('B', 'A')], {'B': 2})
        assert reach.inherited('A') == 2

    def test_a_task_whose_own_pin_explains_its_order_inherits_nothing(self) -> None:
        reach = _reach([_task('A'), _task('B', 'A')], {'B': 2})
        assert reach.inherited('B') is None

    def test_an_own_pin_beaten_by_a_dependents_order_inherits_that_order(self) -> None:
        reach = _reach([_task('X'), _task('Y', 'X')], {'X': 5, 'Y': 2})
        assert reach.inherited('X') == 2

    def test_a_task_no_pin_reaches_inherits_nothing(self) -> None:
        reach = _reach([_task('A'), _task('Z')], {'A': 1})
        assert reach.inherited('Z') is None

    def test_the_empty_reach_has_no_orders(self) -> None:
        assert PinReach.empty().orders == {}
        assert PinReach.empty().inherited('A') is None

    def test_inherits_only_names_a_pinned_tier_task_with_no_stored_pin(self) -> None:
        reach = _reach([_task('A'), _task('B', 'A'), _task('C', 'B'), _task('X')], {'C': 2, 'B': 5})
        assert reach.inherits_only('A')
        assert not reach.inherits_only('B'), 'B has its own stored pin, though C gives it a smaller order'
        assert not reach.inherits_only('C')
        assert not reach.inherits_only('X'), 'no pin reaches X'


class TestCombinedTiers:
    def test_every_pinned_tier_task_reads_pinned_and_every_other_its_base_tier(self) -> None:
        base = {'A': 'low', 'B': 'medium', 'C': 'critical'}
        assert combined_tiers(base, {'A': 2, 'B': 2}) == {'A': PINNED, 'B': PINNED, 'C': 'critical'}

    def test_a_pin_order_for_a_task_with_no_base_tier_still_reads_pinned(self) -> None:
        assert combined_tiers({}, {'A': 1}) == {'A': PINNED}


class TestDispatchRank:
    def test_the_pinned_tier_sorts_first_by_order_then_score_then_id(self) -> None:
        entries = [
            # (task_id, pin_order, score)
            ('10', None, 99.0),
            ('11', 2, 5.0),
            ('12', 1, 1.0),
            ('13', 2, 7.0),
            ('9', None, 50.0),
            ('14', 2, 7.0),
            ('15', None, 99.0),
        ]
        ranked = sorted(entries, key=lambda e: dispatch_rank(e[1], e[2], e[0]))
        assert [e[0] for e in ranked] == ['12', '13', '14', '11', '10', '15', '9']

    def test_the_unpinned_rest_sorts_exactly_as_the_score_order(self) -> None:
        entries = [('7', 3.0), ('x', 3.0), ('3', 3.0), ('5', 9.0), ('b', 1.0)]
        by_rank = sorted(entries, key=lambda e: dispatch_rank(None, e[1], e[0]))
        by_score = sorted(entries, key=lambda e: (-e[1], *id_tie_break(e[0])))
        assert by_rank == by_score

    def test_a_pin_order_of_zero_is_pinned(self) -> None:
        assert dispatch_rank(0, 0.0, '1') < dispatch_rank(None, 1000.0, '1')

    def test_a_pin_reservation_holder_goes_first_inside_its_pin_order_only(self) -> None:
        entries = [
            # (task_id, pin_order, score, holds_pin)
            ('1', 2, 9.0, False),
            ('2', 2, 1.0, True),
            ('3', 1, 0.0, False),
            ('4', 3, 50.0, True),
        ]
        ranked = sorted(entries, key=lambda e: dispatch_rank(e[1], e[2], e[0], holds_pin=e[3]))
        assert [e[0] for e in ranked] == ['3', '2', '1', '4']

    def test_holding_a_pin_reservation_does_not_reorder_the_unpinned_rest(self) -> None:
        assert dispatch_rank(None, 5.0, '1', holds_pin=True) == dispatch_rank(None, 5.0, '1')
