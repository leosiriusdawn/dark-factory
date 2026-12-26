"""The task-role selector: the input a verify carries and the pure per-leg combination of the dimensions (task 8396)."""
from __future__ import annotations

import json
from dataclasses import replace

import pytest

from orchestrator.task_selector import (
    SELECTOR_VERSION,
    LegFacts,
    TaskSelectorInput,
    select_leg,
    selector_context,
)
from orchestrator.verify_selection import (
    LegDisposition,
    LegSelection,
    SelectedFile,
    SelectionReason,
    SelectorMode,
    WouldFullReason,
)

_ROOTS = ('orchestrator/tests',)
_TOUCHED = 'orchestrator/tests/test_touched.py'
_GUARD = 'orchestrator/tests/test_guard.py'
_HOT = 'orchestrator/tests/test_hot.py'
_REACHED = 'orchestrator/tests/test_reached.py'
_NEW = 'orchestrator/tests/test_new.py'
_FLOOR = (SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT), SelectedFile(_GUARD, SelectionReason.REPO_WIDE_KEPT))


_BASE_INPUT = TaskSelectorInput(
    mode=SelectorMode.LOG,
    graph_sha='g' * 40,
    registry_sha='r' * 64,
    wf_days=28,
    new_files=frozenset(),
    hot=frozenset(),
    fresh_modules=frozenset({'orchestrator', 'shared'}),
    reachable=frozenset(),
    blanket={},
)
_BASE_FACTS = LegFacts(module='orchestrator', roots=_ROOTS, floor=_FLOOR, plan_full=False, guard_family=(_GUARD,))


def _input(**overrides: object) -> TaskSelectorInput:
    return replace(_BASE_INPUT, **overrides)


def _facts(**overrides: object) -> LegFacts:
    return replace(_BASE_FACTS, **overrides)


class TestInput:
    @pytest.mark.parametrize('selector_input', [
        _input(),
        _input(
            mode=SelectorMode.ON, new_files=frozenset({_NEW}), hot=frozenset({_HOT}),
            reachable=frozenset({_REACHED}), blanket={'shared': 'shared/uv.lock'},
        ),
        _input(graph_sha=None, hot=None, fresh_modules=None, reachable=None),
    ], ids=['empty', 'populated', 'unavailable'])
    def test_the_wire_shape_round_trips_through_json(self, selector_input):
        wire = json.loads(json.dumps(selector_input.to_dict()))

        assert TaskSelectorInput.from_dict(wire) == selector_input

    def test_an_off_selector_has_no_input(self):
        with pytest.raises(ValueError, match='off') as raised:
            _input(mode=SelectorMode.OFF)

        assert 'mode' in str(raised.value)

    def test_the_blanket_map_cannot_be_mutated_through_the_input(self):
        blanket = {'shared': 'shared/uv.lock'}
        selector_input = _input(blanket=blanket)

        blanket['orchestrator'] = 'orchestrator/uv.lock'

        assert dict(selector_input.blanket) == {'shared': 'shared/uv.lock'}


class TestLegFacts:
    def test_a_narrowable_leg_has_a_floor(self):
        with pytest.raises(ValueError, match='floor') as raised:
            _facts(floor=())

        assert 'orchestrator' in str(raised.value)

    def test_a_full_leg_needs_no_floor(self):
        assert _facts(floor=(), plan_full=True).plan_full is True


class TestFullLegs:
    @pytest.mark.parametrize(('input_overrides', 'facts_overrides', 'reason'), [
        ({}, {'plan_full': True, 'floor': ()}, WouldFullReason.PLAN_FULL),
        ({'blanket': {'orchestrator': 'orchestrator/uv.lock'}}, {}, WouldFullReason.BLANKET),
        ({'hot': None}, {}, WouldFullReason.HISTORY_UNAVAILABLE),
        ({'reachable': None}, {}, WouldFullReason.GRAPH_UNAVAILABLE),
        ({'fresh_modules': None}, {}, WouldFullReason.STALE),
        ({'fresh_modules': frozenset({'shared'})}, {}, WouldFullReason.STALE),
    ], ids=['plan-full', 'blanket', 'no-history', 'no-graph', 'no-freshness', 'stale'])
    def test_a_leg_runs_whole_for_its_reason(self, input_overrides, facts_overrides, reason):
        leg, full_reason = select_leg(_input(**input_overrides), _facts(**facts_overrides))

        assert leg == LegSelection('orchestrator', LegDisposition.RAN_FULL)
        assert full_reason is reason

    @pytest.mark.parametrize(('input_overrides', 'facts_overrides', 'reason'), [
        ({'blanket': {'orchestrator': 'x'}, 'hot': None}, {'plan_full': True}, WouldFullReason.PLAN_FULL),
        ({'blanket': {'orchestrator': 'x'}, 'hot': None}, {}, WouldFullReason.BLANKET),
        ({'hot': None, 'reachable': None}, {}, WouldFullReason.HISTORY_UNAVAILABLE),
        ({'reachable': None, 'fresh_modules': None}, {}, WouldFullReason.GRAPH_UNAVAILABLE),
    ], ids=['plan-full-first', 'blanket-before-history', 'history-before-graph', 'graph-before-staleness'])
    def test_the_first_reason_in_precedence_order_wins(self, input_overrides, facts_overrides, reason):
        assert select_leg(_input(**input_overrides), _facts(**facts_overrides))[1] is reason

    def test_a_blanket_for_another_leg_does_not_fire(self):
        leg, full_reason = select_leg(_input(blanket={'shared': 'shared/uv.lock'}), _facts())

        assert leg.disposition is LegDisposition.RAN_NARROWED
        assert full_reason is None


class TestNarrowedLegs:
    def test_the_floor_alone_is_selected_as_it_is(self):
        leg, full_reason = select_leg(_input(), _facts())

        assert leg == LegSelection('orchestrator', LegDisposition.RAN_NARROWED, _FLOOR)
        assert full_reason is None

    def test_each_dimension_adds_its_files_after_the_floor_in_path_order(self):
        selector_input = _input(
            new_files=frozenset({_NEW}), hot=frozenset({_HOT}), reachable=frozenset({_REACHED}),
        )
        guard_b = 'orchestrator/tests/test_a_guard.py'

        leg, _ = select_leg(selector_input, _facts(guard_family=(_GUARD, guard_b)))

        assert leg.files == (
            *_FLOOR,
            SelectedFile(guard_b, SelectionReason.REPO_WIDE_KEPT),
            SelectedFile(_HOT, SelectionReason.WINDOW_KEPT),
            SelectedFile(_NEW, SelectionReason.NEW_KEPT),
            SelectedFile(_REACHED, None),
        )

    def test_a_new_floor_file_keeps_its_place_as_new_kept(self):
        leg, _ = select_leg(_input(new_files=frozenset({_TOUCHED})), _facts())

        assert leg.files == (SelectedFile(_TOUCHED, SelectionReason.NEW_KEPT), _FLOOR[1])

    @pytest.mark.parametrize(('selector_input', 'path', 'reason'), [
        (_input(new_files=frozenset({_HOT}), hot=frozenset({_HOT}), reachable=frozenset({_HOT})), _HOT,
         SelectionReason.NEW_KEPT),
        (_input(hot=frozenset({_HOT}), reachable=frozenset({_HOT})), _HOT, SelectionReason.WINDOW_KEPT),
        (_input(hot=frozenset({_GUARD}), reachable=frozenset({_GUARD})), _GUARD, SelectionReason.REPO_WIDE_KEPT),
    ], ids=['new-before-hot', 'hot-before-reach', 'floor-before-all'])
    def test_a_path_in_several_dimensions_is_listed_once_by_the_first(self, selector_input, path, reason):
        leg, _ = select_leg(selector_input, _facts())

        assert [file.reason for file in leg.files if file.path == path] == [reason]

    def test_only_collectable_tests_under_the_leg_roots_are_added(self):
        selector_input = _input(
            new_files=frozenset({'orchestrator/src/orchestrator/new_module.py', 'orchestrator/tests/helpers.py'}),
            hot=frozenset({'shared/tests/test_hot.py'}),
            reachable=frozenset({'orchestrator/tests-extra/test_x.py', 'orchestrator/tests/conftest.py'}),
        )

        leg, _ = select_leg(selector_input, _facts())

        assert leg.files == _FLOOR

    def test_a_root_that_names_a_file_admits_that_file(self):
        root = 'tests/scripts/test_only.py'
        floor = (SelectedFile('tests/other/test_floor.py', None),)

        leg, _ = select_leg(_input(hot=frozenset({root})), _facts(roots=(root, 'tests/other'), floor=floor))

        assert leg.files == (*floor, SelectedFile(root, SelectionReason.WINDOW_KEPT))

    @pytest.mark.parametrize('selector_input', [
        _input(),
        _input(new_files=frozenset({_TOUCHED, _NEW}), hot=frozenset({_GUARD, _HOT})),
        _input(reachable=frozenset({_TOUCHED, _REACHED})),
    ])
    def test_the_floor_files_are_always_selected(self, selector_input):
        leg, _ = select_leg(selector_input, _facts())

        assert {file.path for file in _FLOOR} <= {file.path for file in leg.files}


class TestCoveredLegs:
    def test_a_selection_naming_every_collectable_test_of_the_leg_runs_it_whole(self):
        collectable = frozenset({_TOUCHED, _GUARD, _REACHED})

        decision = select_leg(_input(reachable=frozenset({_REACHED})), _facts(collectable=collectable))

        assert decision == (LegSelection('orchestrator', LegDisposition.RAN_FULL), WouldFullReason.COVERS_LEG)

    @pytest.mark.parametrize('collectable', [
        None, frozenset(), frozenset({_TOUCHED, _GUARD, _REACHED, _HOT}),
    ], ids=['unlisted', 'none-listed', 'one-left-out'])
    def test_otherwise_the_leg_stays_narrowed(self, collectable):
        leg, full_reason = select_leg(_input(reachable=frozenset({_REACHED})), _facts(collectable=collectable))

        assert leg.disposition is LegDisposition.RAN_NARROWED
        assert full_reason is None


class TestSelectorContext:
    def test_the_decisions_become_the_would_be_selection(self):
        narrowed = LegSelection('orchestrator', LegDisposition.RAN_NARROWED, _FLOOR)
        whole = LegSelection('shared', LegDisposition.RAN_FULL)
        selector_input = _input(mode=SelectorMode.ON)

        context = selector_context(selector_input, [(narrowed, None), (whole, WouldFullReason.STALE)])

        assert context.selector_version == SELECTOR_VERSION == 'task-c1-v1'
        assert (context.mode, context.graph_sha, context.registry_sha, context.wf_days) == (
            SelectorMode.ON, 'g' * 40, 'r' * 64, 28,
        )
        assert context.would_select == (narrowed, whole)
        assert dict(context.full_reasons) == {'shared': WouldFullReason.STALE}

    def test_no_decisions_are_an_empty_would_be_selection(self):
        context = selector_context(_input(), [])

        assert context.would_select == ()
        assert dict(context.full_reasons) == {}
