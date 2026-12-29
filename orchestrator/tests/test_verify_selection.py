"""What a task-role verify selected per test file, and why: the record and its one decoder (task 8403)."""

from __future__ import annotations

import json
from collections.abc import MutableMapping

import pytest

from orchestrator.verify_selection import (
    FLOOR_SELECTOR,
    FileSelection,
    LegDisposition,
    LegSelection,
    SelectedFile,
    SelectionReason,
    SelectorContext,
    SelectorMode,
    TaskSelectionRecord,
    WouldFullReason,
    node_selection_of,
    selection_of,
)

_TOUCHED = 'orchestrator/tests/test_touched.py'
_GUARD = 'orchestrator/tests/test_guard.py'
_UNTOUCHED = 'orchestrator/tests/test_untouched.py'
_CONSUMER = 'orchestrator/tests/test_consumer.py'
_HOT = 'orchestrator/tests/test_hot.py'

_WOULD_BE_LEGS = (
    LegSelection('orchestrator', LegDisposition.RAN_NARROWED, (
        SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT),
        SelectedFile(_GUARD, SelectionReason.REPO_WIDE_KEPT),
        SelectedFile(_CONSUMER, None),
        SelectedFile(_HOT, SelectionReason.WINDOW_KEPT),
    )),
    LegSelection('shared', LegDisposition.RAN_FULL),
)


def _log_selector(
    would_select: tuple[LegSelection, ...] = _WOULD_BE_LEGS,
    full_reasons: dict[str, WouldFullReason] | None = None,
    mode: SelectorMode = SelectorMode.LOG,
) -> SelectorContext:
    return SelectorContext(
        selector_version='task-hot-v1',
        mode=mode,
        graph_sha='g' * 40,
        registry_sha='r' * 40,
        wf_days=28,
        would_select=would_select,
        full_reasons={'shared': WouldFullReason.STALE} if full_reasons is None else full_reasons,
    )


def _narrowed(module: str, *files: SelectedFile) -> LegSelection:
    return LegSelection(module, LegDisposition.RAN_NARROWED, files)


def _record(*legs: LegSelection, selector: SelectorContext = FLOOR_SELECTOR) -> TaskSelectionRecord:
    return TaskSelectionRecord(selector=selector, legs=legs)


def _every_disposition_record() -> TaskSelectionRecord:
    return _record(
        _narrowed(
            'orchestrator',
            SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT),
            SelectedFile(_GUARD, SelectionReason.REPO_WIDE_KEPT, (f'{_GUARD}::test_one', f'{_GUARD}::test_two')),
            SelectedFile(_CONSUMER, None),
        ),
        LegSelection('shared', LegDisposition.RAN_FULL),
        LegSelection('fused-memory', LegDisposition.CACHED),
        LegSelection('escalation', LegDisposition.NOT_RUN),
        selector=_log_selector(),
    )


class TestVocabulary:
    def test_selection_reason_is_the_task_eight_plus_narrowed_out(self):
        assert {str(reason) for reason in SelectionReason} == {
            'unreachable', 'repo_wide_kept', 'window_kept', 'new_kept', 'touched_kept',
            'cached', 'canary_sampled', 'policy_leg_not_run', 'narrowed_out',
        }

    def test_selector_mode(self):
        assert {str(mode) for mode in SelectorMode} == {'off', 'log', 'on'}

    def test_leg_disposition(self):
        assert {str(disposition) for disposition in LegDisposition} == {
            'ran_full', 'ran_narrowed', 'cached', 'not_run',
        }

    def test_would_full_reason(self):
        assert {str(reason) for reason in WouldFullReason} == {
            'plan_full', 'blanket', 'stale', 'history_unavailable', 'graph_unavailable', 'covers_leg',
        }


class TestWireShape:
    def test_to_dict_is_json_native(self):
        rendered = _every_disposition_record().to_dict()

        assert json.loads(json.dumps(rendered)) == rendered

    def test_round_trip_holds_every_disposition_and_a_log_selector(self):
        record = _every_disposition_record()

        assert TaskSelectionRecord.from_dict(record.to_dict()) == record

    def test_floor_record_round_trips(self):
        record = _record(LegSelection('', LegDisposition.RAN_FULL))

        assert TaskSelectionRecord.from_dict(record.to_dict()) == record

    def test_the_would_be_selection_renders_as_legs_and_reasons(self):
        rendered = _record(selector=_log_selector()).to_dict()['selector']

        assert rendered['would_select'] == [leg.to_dict() for leg in _WOULD_BE_LEGS]
        assert rendered['full_reasons'] == {'shared': 'stale'}
        assert 'would_skip' not in rendered

    def test_an_off_selector_renders_no_would_be_selection(self):
        rendered = FLOOR_SELECTOR.to_dict()

        assert rendered['would_select'] is None
        assert rendered['full_reasons'] == {}

    def test_full_reasons_render_in_module_order(self):
        selector = _log_selector(
            (LegSelection('shared', LegDisposition.RAN_FULL), LegSelection('fused-memory', LegDisposition.RAN_FULL)),
            {'shared': WouldFullReason.BLANKET, 'fused-memory': WouldFullReason.PLAN_FULL},
        )

        rendered = selector.to_dict()

        assert list(rendered['full_reasons']) == ['fused-memory', 'shared']

    @pytest.mark.parametrize('mode', [SelectorMode.LOG, SelectorMode.ON])
    def test_a_selector_round_trips(self, mode):
        selector = _log_selector(mode=mode)

        assert SelectorContext.from_dict(json.loads(json.dumps(selector.to_dict()))) == selector

    def test_a_legacy_floor_selector_decodes_to_the_floor_selector(self):
        legacy = {
            'selector_version': 'task-floor-v1', 'mode': 'off',
            'graph_sha': None, 'registry_sha': None, 'wf_days': None, 'would_skip': None,
        }

        assert SelectorContext.from_dict(legacy) == FLOOR_SELECTOR

    def test_a_legacy_non_null_would_skip_is_refused(self):
        legacy = {
            'selector_version': 'task-hot-v1', 'mode': 'log',
            'graph_sha': None, 'registry_sha': None, 'wf_days': None, 'would_skip': [_UNTOUCHED],
        }

        with pytest.raises(ValueError, match='would_skip') as raised:
            SelectorContext.from_dict(legacy)

        assert _UNTOUCHED in str(raised.value)

    def test_enum_values_render_as_strings(self):
        rendered = _every_disposition_record().to_dict()

        assert rendered['selector']['mode'] == 'log'
        assert [leg['disposition'] for leg in rendered['legs']] == ['ran_narrowed', 'ran_full', 'cached', 'not_run']
        assert [file['reason'] for file in rendered['legs'][0]['files']] == ['touched_kept', 'repo_wide_kept', None]


class TestInvariants:
    @pytest.mark.parametrize('disposition', [LegDisposition.RAN_FULL, LegDisposition.CACHED, LegDisposition.NOT_RUN])
    def test_only_a_narrowed_leg_lists_files(self, disposition):
        with pytest.raises(ValueError, match='ran_narrowed') as raised:
            LegSelection('orchestrator', disposition, (SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT),))

        assert str(disposition) in str(raised.value)
        assert _TOUCHED in str(raised.value)

    def test_a_narrowed_leg_lists_at_least_one_file(self):
        with pytest.raises(ValueError, match='ran_narrowed') as raised:
            LegSelection('orchestrator', LegDisposition.RAN_NARROWED, ())

        assert 'orchestrator' in str(raised.value)

    def test_a_leg_lists_each_file_once(self):
        with pytest.raises(ValueError, match='once') as raised:
            _narrowed(
                'orchestrator',
                SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT),
                SelectedFile(_TOUCHED, SelectionReason.REPO_WIDE_KEPT),
            )

        assert _TOUCHED in str(raised.value)

    def test_a_record_holds_one_leg_per_module(self):
        with pytest.raises(ValueError, match='one leg per module') as raised:
            _record(LegSelection('shared', LegDisposition.RAN_FULL), LegSelection('shared', LegDisposition.CACHED))

        assert 'shared' in str(raised.value)

    @pytest.mark.parametrize(('mode', 'would_select'), [
        (SelectorMode.OFF, (LegSelection('shared', LegDisposition.RAN_FULL),)),
        (SelectorMode.OFF, ()),
        (SelectorMode.LOG, None),
        (SelectorMode.ON, None),
    ])
    def test_would_select_is_none_iff_mode_off(self, mode, would_select):
        full_reasons = {'shared': WouldFullReason.STALE} if would_select else {}

        with pytest.raises(ValueError, match='would_select') as raised:
            SelectorContext('v', mode, None, None, None, would_select, full_reasons)

        assert str(mode) in str(raised.value)

    @pytest.mark.parametrize('disposition', [LegDisposition.CACHED, LegDisposition.NOT_RUN])
    def test_a_would_be_leg_ran(self, disposition):
        with pytest.raises(ValueError, match='ran_full or ran_narrowed') as raised:
            _log_selector((LegSelection('fused-memory', disposition),), {})

        assert 'fused-memory' in str(raised.value)
        assert str(disposition) in str(raised.value)

    def test_the_would_be_selection_holds_one_leg_per_module(self):
        legs = (LegSelection('shared', LegDisposition.RAN_FULL), _narrowed('shared', SelectedFile(_TOUCHED, None)))

        with pytest.raises(ValueError, match='one leg per module') as raised:
            _log_selector(legs, {'shared': WouldFullReason.STALE})

        assert 'shared' in str(raised.value)

    @pytest.mark.parametrize('full_reasons', [
        {},
        {'shared': WouldFullReason.STALE, 'orchestrator': WouldFullReason.BLANKET},
        {'fused-memory': WouldFullReason.PLAN_FULL},
    ])
    def test_full_reasons_name_exactly_the_full_would_be_legs(self, full_reasons):
        with pytest.raises(ValueError, match='full_reasons') as raised:
            _log_selector(_WOULD_BE_LEGS, full_reasons)

        assert "'shared'" in str(raised.value)

    def test_full_reasons_cannot_be_mutated_through_the_selector(self):
        reasons = {'shared': WouldFullReason.STALE}
        selector = _log_selector(_WOULD_BE_LEGS, reasons)

        reasons['shared'] = WouldFullReason.BLANKET

        assert selector.full_reasons['shared'] is WouldFullReason.STALE
        assert not isinstance(selector.full_reasons, MutableMapping)

    def test_an_off_selector_has_no_full_reasons(self):
        with pytest.raises(ValueError, match='full_reasons'):
            SelectorContext('v', SelectorMode.OFF, None, None, None, None, {'shared': WouldFullReason.STALE})

    def test_node_ids_belong_to_their_file(self):
        stray = f'{_GUARD}::test_one'

        with pytest.raises(ValueError, match='node_ids') as raised:
            SelectedFile(_TOUCHED, SelectionReason.REPO_WIDE_KEPT, (stray,))

        assert stray in str(raised.value)
        assert _TOUCHED in str(raised.value)

    def test_a_node_id_of_a_path_prefix_does_not_belong(self):
        with pytest.raises(ValueError, match='node_ids'):
            SelectedFile('a/tests/test_g.py', None, ('a/tests/test_g.pyx::test_one',))


class TestSelectionOf:
    def test_not_run_leg(self):
        record = _every_disposition_record()

        assert selection_of(record, 'escalation/tests/test_x.py') == FileSelection(
            False, SelectionReason.POLICY_LEG_NOT_RUN, True, SelectionReason.POLICY_LEG_NOT_RUN,
        )

    def test_cached_leg(self):
        record = _every_disposition_record()

        assert selection_of(record, 'fused-memory/tests/test_x.py') == FileSelection(
            False, SelectionReason.CACHED, True, SelectionReason.POLICY_LEG_NOT_RUN,
        )

    def test_full_leg(self):
        record = _every_disposition_record()

        assert selection_of(record, 'shared/tests/test_x.py') == FileSelection(True, None, False, None)

    @pytest.mark.parametrize(('path', 'reason'), [
        (_TOUCHED, SelectionReason.TOUCHED_KEPT),
        (_GUARD, SelectionReason.REPO_WIDE_KEPT),
        (_CONSUMER, None),
    ])
    def test_listed_file_of_a_narrowed_leg(self, path, reason):
        assert selection_of(_every_disposition_record(), path).selected is True
        assert selection_of(_every_disposition_record(), path).reason == reason

    def test_a_file_listed_by_node_ids_ran_only_partly(self):
        assert selection_of(_every_disposition_record(), _GUARD) == FileSelection(
            True, SelectionReason.REPO_WIDE_KEPT, False, SelectionReason.REPO_WIDE_KEPT, partial=True,
        )

    def test_a_file_listed_whole_ran_whole(self):
        assert selection_of(_every_disposition_record(), _TOUCHED).partial is False

    def test_a_skipped_file_cannot_be_partial(self):
        with pytest.raises(ValueError, match='partial'):
            FileSelection(False, SelectionReason.NARROWED_OUT, None, partial=True)

    def test_unlisted_file_of_a_narrowed_leg_is_narrowed_out(self):
        assert selection_of(_every_disposition_record(), _UNTOUCHED) == FileSelection(
            False, SelectionReason.NARROWED_OUT, True, SelectionReason.UNREACHABLE,
        )

    def test_a_path_no_leg_owns(self):
        record = _record(LegSelection('shared', LegDisposition.RAN_FULL))

        assert selection_of(record, 'reify/tests/test_x.py') == FileSelection(
            False, SelectionReason.POLICY_LEG_NOT_RUN, None,
        )


class TestNodeSelectionOf:
    def _record(self) -> TaskSelectionRecord:
        return _record(
            _narrowed(
                'orchestrator',
                SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT),
                SelectedFile(_GUARD, SelectionReason.REPO_WIDE_KEPT, (
                    f'{_GUARD}::test_one', f'{_GUARD}::TestGroup',
                )),
            ),
            LegSelection('shared', LegDisposition.RAN_FULL),
        )

    @pytest.mark.parametrize('node_id', [
        f'{_GUARD}::test_one',
        f'{_GUARD}::test_one[param]',
        f'{_GUARD}::TestGroup::test_member',
        _GUARD,
    ])
    def test_a_test_the_partly_run_file_ran_was_selected(self, node_id):
        assert node_selection_of(self._record(), node_id) == FileSelection(
            True, SelectionReason.REPO_WIDE_KEPT, None, partial=True,
        )

    @pytest.mark.parametrize('node_id', [f'{_GUARD}::test_two', f'{_GUARD}::test_one_more'])
    def test_a_test_the_partly_run_file_did_not_run_was_narrowed_out(self, node_id):
        assert node_selection_of(self._record(), node_id) == FileSelection(
            False, SelectionReason.NARROWED_OUT, None,
        )

    @pytest.mark.parametrize(('node_id', 'expected'), [
        (f'{_TOUCHED}::test_any', FileSelection(True, SelectionReason.TOUCHED_KEPT, None)),
        (f'{_UNTOUCHED}::test_any', FileSelection(False, SelectionReason.NARROWED_OUT, None)),
        ('shared/tests/test_x.py::test_any', FileSelection(True, None, None)),
        ('reify/tests/test_x.py::test_any', FileSelection(False, SelectionReason.POLICY_LEG_NOT_RUN, None)),
    ])
    def test_any_other_test_takes_its_file_selection(self, node_id, expected):
        assert node_selection_of(self._record(), node_id) == expected


class TestListed:
    def test_a_narrowed_leg_finds_each_listed_file_by_its_path(self):
        files = (SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT), SelectedFile(_GUARD, SelectionReason.REPO_WIDE_KEPT))
        leg = _narrowed('orchestrator', *files)

        assert [leg.listed(file.path) for file in files] == list(files)
        assert leg.listed(_UNTOUCHED) is None

    def test_a_leg_listing_nothing_finds_nothing(self):
        assert LegSelection('orchestrator', LegDisposition.RAN_FULL).listed(_TOUCHED) is None


class TestOwningLeg:
    def test_longest_prefix_wins_over_the_fallback_leg(self):
        record = _record(
            LegSelection('', LegDisposition.NOT_RUN),
            LegSelection('tests/scripts', LegDisposition.RAN_FULL),
        )

        assert selection_of(record, 'tests/scripts/test_x.py').selected is True
        assert selection_of(record, 'tests/test_other.py').reason is SelectionReason.POLICY_LEG_NOT_RUN

    def test_longest_prefix_wins_regardless_of_leg_order(self):
        record = _record(
            LegSelection('tests/scripts', LegDisposition.RAN_FULL),
            LegSelection('', LegDisposition.CACHED),
        )

        assert selection_of(record, 'tests/scripts/test_x.py').selected is True
        assert selection_of(record, 'tests/test_other.py').reason is SelectionReason.CACHED

    def test_the_fallback_leg_owns_every_path(self):
        record = _record(LegSelection('', LegDisposition.RAN_FULL))

        assert selection_of(record, 'anything/at/all.py').selected is True

    def test_a_sibling_sharing_a_string_prefix_does_not_own(self):
        record = _record(LegSelection('orchestrator', LegDisposition.RAN_FULL))

        assert selection_of(record, 'orchestrator-x/tests/test_x.py').reason is SelectionReason.POLICY_LEG_NOT_RUN

    def test_a_path_equal_to_the_prefix_is_owned(self):
        record = _record(LegSelection('orchestrator', LegDisposition.RAN_FULL))

        assert selection_of(record, 'orchestrator').selected is True


class TestWouldBeSelection:
    """The would-be selection decodes through the same owning-leg rule as the real one."""

    def test_none_in_off_mode(self):
        selection = selection_of(_record(LegSelection('', LegDisposition.RAN_FULL)), _UNTOUCHED)

        assert (selection.would_skip, selection.would_reason) == (None, None)

    @pytest.mark.parametrize(('path', 'expected'), [
        (_TOUCHED, (False, SelectionReason.TOUCHED_KEPT)),
        (_HOT, (False, SelectionReason.WINDOW_KEPT)),
        (_CONSUMER, (False, None)),
        (_UNTOUCHED, (True, SelectionReason.UNREACHABLE)),
        ('shared/tests/test_x.py', (False, None)),
        ('escalation/tests/test_x.py', (True, SelectionReason.POLICY_LEG_NOT_RUN)),
    ])
    def test_decoded_from_the_would_be_legs(self, path, expected):
        selection = selection_of(_record(LegSelection('', LegDisposition.RAN_FULL), selector=_log_selector()), path)

        assert (selection.would_skip, selection.would_reason) == expected

    def test_independent_of_the_real_selection(self):
        record = _record(LegSelection('orchestrator', LegDisposition.RAN_FULL), selector=_log_selector())

        assert selection_of(record, _HOT) == FileSelection(True, None, False, SelectionReason.WINDOW_KEPT)
        assert selection_of(record, _UNTOUCHED) == FileSelection(True, None, True, SelectionReason.UNREACHABLE)

    def test_the_longest_would_be_prefix_owns(self):
        selector = _log_selector(
            (LegSelection('', LegDisposition.RAN_FULL), _narrowed('tests/scripts', SelectedFile(_TOUCHED, None))),
            {'': WouldFullReason.PLAN_FULL},
        )
        record = _record(selector=selector)

        assert selection_of(record, 'tests/scripts/test_x.py').would_reason is SelectionReason.UNREACHABLE
        assert selection_of(record, 'tests/test_other.py').would_skip is False

    def test_a_node_takes_its_files_would_be_values(self):
        record = _every_disposition_record()

        narrowed_node = node_selection_of(record, f'{_GUARD}::test_three')
        listed_node = node_selection_of(record, f'{_GUARD}::test_one')
        unreached_node = node_selection_of(record, f'{_UNTOUCHED}::test_any')

        assert narrowed_node == FileSelection(
            False, SelectionReason.NARROWED_OUT, False, SelectionReason.REPO_WIDE_KEPT,
        )
        assert (listed_node.would_skip, listed_node.would_reason) == (False, SelectionReason.REPO_WIDE_KEPT)
        assert (unreached_node.would_skip, unreached_node.would_reason) == (True, SelectionReason.UNREACHABLE)

    def test_a_would_reason_needs_a_would_skip(self):
        with pytest.raises(ValueError, match='would_reason'):
            FileSelection(True, None, None, SelectionReason.UNREACHABLE)


class TestFloorSelector:
    def test_floor_selector_is_off_with_no_history_fields(self):
        expected = SelectorContext(
            selector_version='task-floor-v1',
            mode=SelectorMode.OFF,
            graph_sha=None,
            registry_sha=None,
            wf_days=None,
            would_select=None,
            full_reasons={},
        )

        assert expected == FLOOR_SELECTOR
