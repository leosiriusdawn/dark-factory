"""What a task-role verify selected per test file, and why: the record and its one decoder (task 8403)."""

from __future__ import annotations

import json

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
    node_selection_of,
    selection_of,
)

_TOUCHED = 'orchestrator/tests/test_touched.py'
_GUARD = 'orchestrator/tests/test_guard.py'
_UNTOUCHED = 'orchestrator/tests/test_untouched.py'


def _log_selector(would_skip: frozenset[str] = frozenset({_UNTOUCHED})) -> SelectorContext:
    return SelectorContext(
        selector_version='task-hot-v1',
        mode=SelectorMode.LOG,
        graph_sha='g' * 40,
        registry_sha='r' * 40,
        wf_days=14,
        would_skip=would_skip,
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
            SelectedFile('orchestrator/tests/test_consumer.py', None),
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

    def test_would_skip_renders_sorted(self):
        selector = _log_selector(frozenset({'b/tests/test_b.py', 'a/tests/test_a.py'}))

        rendered = _record(selector=selector).to_dict()

        assert rendered['selector']['would_skip'] == ['a/tests/test_a.py', 'b/tests/test_b.py']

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

    @pytest.mark.parametrize(('mode', 'would_skip'), [
        (SelectorMode.OFF, frozenset({_UNTOUCHED})),
        (SelectorMode.LOG, None),
        (SelectorMode.ON, None),
    ])
    def test_would_skip_is_none_iff_mode_off(self, mode, would_skip):
        with pytest.raises(ValueError, match='would_skip') as raised:
            SelectorContext('v', mode, None, None, None, would_skip)

        assert str(mode) in str(raised.value)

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
            False, SelectionReason.POLICY_LEG_NOT_RUN, False,
        )

    def test_cached_leg(self):
        record = _every_disposition_record()

        assert selection_of(record, 'fused-memory/tests/test_x.py') == FileSelection(
            False, SelectionReason.CACHED, False,
        )

    def test_full_leg(self):
        record = _every_disposition_record()

        assert selection_of(record, 'shared/tests/test_x.py') == FileSelection(True, None, False)

    @pytest.mark.parametrize(('path', 'reason'), [
        (_TOUCHED, SelectionReason.TOUCHED_KEPT),
        (_GUARD, SelectionReason.REPO_WIDE_KEPT),
        ('orchestrator/tests/test_consumer.py', None),
    ])
    def test_listed_file_of_a_narrowed_leg(self, path, reason):
        assert selection_of(_every_disposition_record(), path).selected is True
        assert selection_of(_every_disposition_record(), path).reason == reason

    def test_a_file_listed_by_node_ids_ran_only_partly(self):
        assert selection_of(_every_disposition_record(), _GUARD) == FileSelection(
            True, SelectionReason.REPO_WIDE_KEPT, False, partial=True,
        )

    def test_a_file_listed_whole_ran_whole(self):
        assert selection_of(_every_disposition_record(), _TOUCHED).partial is False

    def test_a_skipped_file_cannot_be_partial(self):
        with pytest.raises(ValueError, match='partial'):
            FileSelection(False, SelectionReason.NARROWED_OUT, None, partial=True)

    def test_unlisted_file_of_a_narrowed_leg_is_narrowed_out(self):
        assert selection_of(_every_disposition_record(), _UNTOUCHED) == FileSelection(
            False, SelectionReason.NARROWED_OUT, True,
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


class TestWouldSkip:
    def test_none_in_off_mode(self):
        record = _record(LegSelection('', LegDisposition.RAN_FULL))

        assert selection_of(record, _UNTOUCHED).would_skip is None

    @pytest.mark.parametrize(('path', 'expected'), [(_UNTOUCHED, True), (_TOUCHED, False)])
    def test_membership_in_log_mode(self, path, expected):
        record = _record(LegSelection('', LegDisposition.RAN_FULL), selector=_log_selector())

        assert selection_of(record, path).would_skip is expected


class TestFloorSelector:
    def test_floor_selector_is_off_with_no_history_fields(self):
        expected = SelectorContext(
            selector_version='task-floor-v1',
            mode=SelectorMode.OFF,
            graph_sha=None,
            registry_sha=None,
            wf_days=None,
            would_skip=None,
        )

        assert expected == FLOOR_SELECTOR
