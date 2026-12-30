"""The value types of a red task verify's record and of the green that follows one."""

from __future__ import annotations

import pytest

from orchestrator.task_verify_reds import (
    FAILING_TEST_IDS_CAP,
    ChangedFileSplit,
    FailingTests,
    GreenAfterRed,
    TaskVerifyRed,
    is_test_path,
)

_RED_SHA = 'a' * 40
_GREEN_SHA = 'b' * 40
_BASE_SHA = 'c' * 40


class TestFailingTestsOf:
    def test_count_is_exact_while_ids_are_capped_and_every_file_is_kept(self) -> None:
        files = [f'pkg/tests/test_{name}.py' for name in ('a', 'b', 'c')]
        node_ids = [f'{files[i % 3]}::test_{i:04d}' for i in range(FAILING_TEST_IDS_CAP + 7)]

        failing = FailingTests.of(reversed(node_ids + node_ids[:5]))

        assert failing.count == FAILING_TEST_IDS_CAP + 7
        assert failing.ids == tuple(sorted(node_ids))[:FAILING_TEST_IDS_CAP]
        assert failing.files == tuple(files)

    def test_a_single_failure_is_one_id_in_one_file(self) -> None:
        failing = FailingTests.of(['pkg/tests/test_a.py::TestX::test_y[p-1]'])

        assert (failing.count, failing.ids, failing.files) == (
            1, ('pkg/tests/test_a.py::TestX::test_y[p-1]',), ('pkg/tests/test_a.py',),
        )

    def test_no_failures_is_an_empty_record(self) -> None:
        assert FailingTests.of([]) == FailingTests(count=0, ids=(), files=())

    def test_files_are_capped_too(self) -> None:
        node_ids = [f'pkg/tests/test_{i:04d}.py::test_x' for i in range(FAILING_TEST_IDS_CAP + 1)]

        failing = FailingTests.of(node_ids)

        assert len(failing.files) == FAILING_TEST_IDS_CAP
        assert failing.files == tuple(sorted(n.partition('::')[0] for n in node_ids))[:FAILING_TEST_IDS_CAP]


class TestFailingTestsInvariants:
    def test_more_ids_than_the_cap_is_refused_naming_the_length(self) -> None:
        ids = tuple(f't.py::test_{i}' for i in range(FAILING_TEST_IDS_CAP + 1))
        with pytest.raises(ValueError, match=str(FAILING_TEST_IDS_CAP + 1)):
            FailingTests(count=len(ids), ids=ids, files=('t.py',))

    def test_more_files_than_the_cap_is_refused_naming_the_length(self) -> None:
        files = tuple(f't_{i}.py' for i in range(FAILING_TEST_IDS_CAP + 1))
        with pytest.raises(ValueError, match=str(FAILING_TEST_IDS_CAP + 1)):
            FailingTests(count=1, ids=('t_0.py::test_x',), files=files)

    def test_a_count_below_the_ids_is_refused_naming_both(self) -> None:
        with pytest.raises(ValueError, match=r'count=1.*2'):
            FailingTests(count=1, ids=('t.py::test_a', 't.py::test_b'), files=('t.py',))


@pytest.mark.parametrize(('path', 'expected'), [
    ('pkg/tests/test_a.py', True),
    ('test_top.py', True),
    ('pkg/a_test.py', True),
    ('pkg/tests/conftest.py', True),
    ('pkg/tests/helpers.py', True),
    ('pkg/tests/fixtures/data.json', True),
    ('tests/fixtures/data.json', True),
    ('pkg/src/pkg/a.py', False),
    ('docs/notes.md', False),
    ('pyproject.toml', False),
    ('pkg/src/pkg/tests.json', False),
])
def test_is_test_path(path: str, expected: bool) -> None:
    assert is_test_path(path) is expected


class TestChangedFileSplit:
    def test_each_changed_path_lands_in_exactly_one_sorted_bucket(self) -> None:
        split = ChangedFileSplit.of(
            ['src/b.py', 'tests/test_other.py', 'tests/test_app.py', 'src/a.py', 'tests/fixtures/data.json'],
            ['tests/test_app.py', 'tests/test_gone.py'],
        )

        assert split == ChangedFileSplit(
            failing_test_files=('tests/test_app.py',),
            other_test_files=('tests/fixtures/data.json', 'tests/test_other.py'),
            non_test_files=('src/a.py', 'src/b.py'),
        )

    def test_nothing_changed_gives_three_empty_buckets(self) -> None:
        assert ChangedFileSplit.of([], ['tests/test_app.py']) == ChangedFileSplit((), (), ())

    def test_no_failing_files_puts_every_test_path_in_other_test_files(self) -> None:
        split = ChangedFileSplit.of(['tests/test_app.py', 'src/a.py'], ())

        assert split == ChangedFileSplit((), ('tests/test_app.py',), ('src/a.py',))

    def test_overlapping_buckets_are_refused_naming_the_path(self) -> None:
        with pytest.raises(ValueError, match='tests/test_app.py'):
            ChangedFileSplit(('tests/test_app.py',), ('tests/test_app.py',), ())

    def test_to_dict_carries_the_three_buckets_as_lists(self) -> None:
        split = ChangedFileSplit(('tests/test_app.py',), ('tests/test_other.py',), ('src/a.py',))

        assert split.to_dict() == {
            'failing_test_files': ['tests/test_app.py'],
            'other_test_files': ['tests/test_other.py'],
            'non_test_files': ['src/a.py'],
        }


_TEST_UNIT = {'deployed_sha': 'd' * 40, 'sessions': [{'module': 'alpha', 'leg': 'test'}], 'no_verdict': None}


def _red(failing: FailingTests | None, *, test_unit: dict | None = None) -> TaskVerifyRed:
    return TaskVerifyRed(
        attempt=2, sha=_RED_SHA, base_sha=_BASE_SHA, runner='local', duration_ms=1500,
        category='test_failure', run_key='k' * 32, failing=failing, test_unit=test_unit,
    )


class TestTaskVerifyRedEventData:
    def test_a_red_with_recorded_failures_carries_them_as_lists(self) -> None:
        failing = FailingTests.of(['tests/test_app.py::test_b', 'tests/test_app.py::test_a'])

        assert _red(failing, test_unit=_TEST_UNIT).event_data() == {
            'attempt': 2,
            'sha': _RED_SHA,
            'base_sha': _BASE_SHA,
            'runner': 'local',
            'duration_ms': 1500,
            'category': 'test_failure',
            'run_key': 'k' * 32,
            'failing_test_count': 2,
            'failing_test_ids': ['tests/test_app.py::test_a', 'tests/test_app.py::test_b'],
            'failing_test_files': ['tests/test_app.py'],
            'test_unit': _TEST_UNIT,
        }

    def test_a_red_given_no_test_unit_carries_none(self) -> None:
        assert _red(None).event_data()['test_unit'] is None

    def test_a_red_with_no_recorded_failures_carries_none(self) -> None:
        data = _red(None).event_data()

        assert (data['failing_test_count'], data['failing_test_ids'], data['failing_test_files']) == (
            None, None, None,
        )
        assert data.keys() == _red(FailingTests.of([])).event_data().keys()

    @pytest.mark.parametrize('test_unit', [None, _TEST_UNIT], ids=['no-test-unit', 'test-unit'])
    @pytest.mark.parametrize('failing', [
        pytest.param(None, id='no-recorded-failures'),
        pytest.param(FailingTests.of([]), id='no-failures'),
        pytest.param(FailingTests.of(['tests/test_app.py::test_b', 'tests/test_app.py::test_a']), id='failures'),
    ])
    def test_event_data_reads_back_as_the_same_red(
        self, failing: FailingTests | None, test_unit: dict | None,
    ) -> None:
        red = _red(failing, test_unit=test_unit)

        assert TaskVerifyRed.from_event_data(red.event_data()) == red

    def test_a_row_written_before_the_test_unit_field_reads_back_with_none(self) -> None:
        data = _red(None, test_unit=_TEST_UNIT).event_data()
        del data['test_unit']

        assert TaskVerifyRed.from_event_data(data) == _red(None)

    def test_a_row_missing_a_field_is_refused_naming_it(self) -> None:
        data = _red(None).event_data()
        del data['base_sha']

        with pytest.raises(KeyError, match='base_sha'):
            TaskVerifyRed.from_event_data(data)


class TestGreenAfterRed:
    def test_event_data_with_a_split(self) -> None:
        split = ChangedFileSplit(('tests/test_app.py',), (), ('src/a.py',))
        link = GreenAfterRed(
            green_event_id=9, red_event_id=4, red_sha=_RED_SHA, green_sha=_GREEN_SHA, changed_files=split,
        )

        assert link.event_data() == {
            'green_event_id': 9,
            'red_event_id': 4,
            'red_sha': _RED_SHA,
            'green_sha': _GREEN_SHA,
            'changed_files': split.to_dict(),
        }

    def test_event_data_without_a_split(self) -> None:
        link = GreenAfterRed(
            green_event_id=9, red_event_id=4, red_sha=None, green_sha=_GREEN_SHA, changed_files=None,
        )

        assert link.event_data() == {
            'green_event_id': 9, 'red_event_id': 4, 'red_sha': None, 'green_sha': _GREEN_SHA,
            'changed_files': None,
        }

    @pytest.mark.parametrize('red_event_id', [9, 10])
    def test_a_red_not_older_than_the_green_is_refused_naming_both_ids(self, red_event_id: int) -> None:
        with pytest.raises(ValueError, match=rf'{red_event_id}.*9|9.*{red_event_id}'):
            GreenAfterRed(
                green_event_id=9, red_event_id=red_event_id, red_sha=None, green_sha=None, changed_files=None,
            )
