"""The shared failing-test owner index: one owner task per failing test, whichever filer met it."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence

import pytest
from shared.task_metadata import is_known_metadata_key

from orchestrator.failing_test_owner import (
    FAILING_TEST_KEYS,
    FAILING_TEST_SIGHTINGS,
    MAX_OWNED_TESTS,
    OPEN_STATUSES,
    FailingTest,
    Filer,
    LookupFailed,
    OpenOwners,
    OwnerFound,
    OwnerIndexClient,
    failing_tests_of_verify,
    find_open_owners,
    owner_metadata,
    record_sighting,
)
from orchestrator.verify_cache.audit_nodes import PytestNode


class _IndexClient:
    """An in-memory owner index speaking :class:`OwnerIndexClient`."""

    def __init__(self, rows: list[dict] | None = None) -> None:
        self.rows = rows or []
        self.lookups: list[tuple[str, str | None, tuple[str, ...], bool]] = []
        self.writes: list[tuple[str, dict, bool]] = []
        self.lookup_error: Exception | None = None
        self.write_error: Exception | None = None
        self.raises = False

    def own(self, task_id: int, tests: Sequence[FailingTest], status: str = 'pending') -> None:
        self.rows.append({
            'task_id': task_id, 'status': status,
            'matched_value': owner_metadata(tests)[FAILING_TEST_KEYS],
        })

    async def find_tasks_by_metadata(
        self, key: str, value: str | None, statuses: Sequence[str], *, include_value: bool = False,
    ) -> tuple[list[dict], Exception | None]:
        await asyncio.sleep(0)
        self.lookups.append((key, value, tuple(statuses), include_value))
        if self.raises:
            raise RuntimeError('transport down')
        if self.lookup_error is not None:
            return [], self.lookup_error
        return list(self.rows), None

    async def merge_task_metadata(
        self, task_id: str, metadata: dict, *, additive: bool,
    ) -> Exception | None:
        await asyncio.sleep(0)
        self.writes.append((task_id, metadata, additive))
        if self.raises:
            raise RuntimeError('transport down')
        return self.write_error


def _conforms(client: _IndexClient) -> OwnerIndexClient:
    return client


def _find(client: _IndexClient, *tests: FailingTest) -> OpenOwners | LookupFailed:
    return asyncio.run(find_open_owners(_conforms(client), list(tests)))


BARE = FailingTest(None, 'tests/x.py::t')
QUALIFIED = FailingTest('orchestrator', 'tests/x.py::t')


class TestSpelling:
    @pytest.mark.parametrize(('text', 'member', 'node'), [
        ('tests/x.py::T::t[a]', None, 'tests/x.py::T::t[a]'),
        ('orchestrator::tests/x.py::t', 'orchestrator', 'tests/x.py::t'),
        ('tests/x.py', None, 'tests/x.py'),
        ('lint-orchestrator', None, 'lint-orchestrator'),
    ])
    def test_parse_and_str_round_trip(self, text: str, member: str | None, node: str) -> None:
        parsed = FailingTest.parse(text)

        assert parsed == FailingTest(member, node)
        assert str(parsed) == text

    def test_the_audit_spelling_parses_to_the_same_test(self) -> None:
        audit = PytestNode('orchestrator', 'tests/x.py::t')

        assert FailingTest.parse(str(audit)) == FailingTest('orchestrator', 'tests/x.py::t')

    def test_parametrized_ids_share_one_function_key(self) -> None:
        a = FailingTest(None, 'tests/x.py::t[a]')
        b = FailingTest(None, 'tests/x.py::t[b-c[d]]')

        assert a.function_key == b.function_key == 'tests/x.py::t'

    def test_a_bare_test_indexes_its_function_key_alone(self) -> None:
        assert FailingTest(None, 'tests/x.py::t[a]').index_keys == ('tests/x.py::t',)

    def test_a_member_known_test_indexes_bare_then_qualified(self) -> None:
        assert FailingTest('orchestrator', 'tests/x.py::t[a]').index_keys == (
            'tests/x.py::t', 'orchestrator::tests/x.py::t',
        )


class TestFailingTestsOfVerify:
    def test_the_module_attribution_names_the_member(self) -> None:
        tests = failing_tests_of_verify(
            ['tests/x.py::t', 'tests/y.py::u'],
            {'orchestrator': ['tests/x.py::t'], 'shared': ['tests/y.py::u']},
        )

        assert set(tests) == {
            FailingTest('orchestrator', 'tests/x.py::t'), FailingTest('shared', 'tests/y.py::u'),
        }

    def test_without_attribution_the_ids_stay_bare(self) -> None:
        assert failing_tests_of_verify(['tests/x.py::t'], None) == (FailingTest(None, 'tests/x.py::t'),)

    def test_no_ids_is_no_tests(self) -> None:
        assert failing_tests_of_verify(None, None) == ()


class TestOwnerMetadata:
    def test_the_keys_are_sorted_and_de_duplicated(self) -> None:
        metadata = owner_metadata([
            FailingTest('orchestrator', 'tests/x.py::t[a]'),
            FailingTest(None, 'tests/x.py::t[b]'),
            FailingTest(None, 'tests/a.py::s'),
        ])

        assert metadata == {FAILING_TEST_KEYS: [
            'orchestrator::tests/x.py::t', 'tests/a.py::s', 'tests/x.py::t',
        ]}

    def test_it_covers_at_most_max_owned_tests(self) -> None:
        tests = [FailingTest(None, f'tests/x.py::t{i}') for i in range(MAX_OWNED_TESTS + 5)]

        keys = owner_metadata(tests)[FAILING_TEST_KEYS]

        assert keys == sorted(t.function_key for t in tests[:MAX_OWNED_TESTS])

    @pytest.mark.parametrize('key', [FAILING_TEST_KEYS, FAILING_TEST_SIGHTINGS])
    def test_both_keys_are_known_metadata_keys(self, key: str) -> None:
        assert is_known_metadata_key(key)


class TestFindOpenOwners:
    def test_one_presence_lookup_of_open_tasks_whatever_the_number_of_tests(self) -> None:
        client = _IndexClient()

        _find(client, BARE, QUALIFIED, FailingTest(None, 'tests/y.py::u'))

        assert client.lookups == [(FAILING_TEST_KEYS, None, OPEN_STATUSES, True)]
        assert not {'deferred', 'done', 'cancelled'} & set(OPEN_STATUSES)

    def test_no_row_is_no_owner(self) -> None:
        found = _find(_IndexClient(), BARE)

        assert isinstance(found, OpenOwners)
        assert dict(found.by_test) == {}
        assert found.first() is None

    def test_the_lowest_task_id_wins(self) -> None:
        client = _IndexClient()
        client.own(9010, [BARE])
        client.own(9002, [BARE], status='in-progress')
        client.own(9007, [BARE])

        found = _find(client, BARE)

        assert isinstance(found, OpenOwners)
        assert found.by_test[BARE] == OwnerFound('9002', 'in-progress')

    def test_a_sibling_param_finds_the_owner_of_another_param(self) -> None:
        client = _IndexClient()
        client.own(9001, [FailingTest(None, 'tests/x.py::t[a]')])
        sibling = FailingTest(None, 'tests/x.py::t[b]')

        found = _find(client, sibling)

        assert isinstance(found, OpenOwners)
        assert found.by_test[sibling].task_id == '9001'

    def test_a_bare_test_finds_an_owner_indexed_member_qualified(self) -> None:
        client = _IndexClient()
        client.own(9001, [QUALIFIED])

        found = _find(client, BARE)

        assert isinstance(found, OpenOwners)
        assert found.by_test[BARE].task_id == '9001'

    def test_a_member_known_test_finds_a_bare_only_owner(self) -> None:
        client = _IndexClient()
        client.own(9001, [BARE])

        found = _find(client, QUALIFIED)

        assert isinstance(found, OpenOwners)
        assert found.by_test[QUALIFIED].task_id == '9001'

    def test_a_member_known_test_skips_an_owner_of_the_same_function_in_another_member(self) -> None:
        client = _IndexClient()
        client.own(9001, [FailingTest('shared', 'tests/x.py::t')])

        found = _find(client, QUALIFIED)

        assert isinstance(found, OpenOwners)
        assert QUALIFIED not in found.by_test

    def test_a_row_whose_value_is_not_a_list_of_strings_is_skipped(self) -> None:
        client = _IndexClient([
            {'task_id': 9001, 'status': 'pending', '_elided': True, 'truncated_value': '…'},
            {'task_id': 9002, 'status': 'pending', 'matched_value': 'tests/x.py::t'},
            {'task_id': 9003, 'status': 'pending', 'matched_value': [1, 'tests/x.py::t']},
        ])
        client.own(9004, [BARE])

        found = _find(client, BARE)

        assert isinstance(found, OpenOwners)
        assert found.by_test[BARE].task_id == '9004'

    def test_an_error_half_is_a_failed_lookup_carrying_the_reason(self) -> None:
        client = _IndexClient()
        client.lookup_error = ValueError('store unavailable')

        found = _find(client, BARE)

        assert isinstance(found, LookupFailed)
        assert 'store unavailable' in found.reason

    def test_a_raising_client_is_a_failed_lookup(self) -> None:
        client = _IndexClient()
        client.raises = True

        found = _find(client, BARE)

        assert isinstance(found, LookupFailed)
        assert 'transport down' in found.reason

    def test_first_is_the_lowest_id_owner_across_the_tests(self) -> None:
        other = FailingTest(None, 'tests/y.py::u')
        client = _IndexClient()
        client.own(9005, [BARE])
        client.own(9003, [other])

        found = _find(client, BARE, other)

        assert isinstance(found, OpenOwners)
        assert found.first() == OwnerFound('9003', 'pending')

    @pytest.mark.parametrize(('owned', 'sole'), [
        ({9003: ['bare', 'other']}, OwnerFound('9003', 'pending')),
        ({9003: ['bare']}, None),
        ({9003: ['bare'], 9005: ['other']}, None),
    ], ids=['one-owns-all', 'one-unowned', 'two-owners'])
    def test_the_sole_owner_owns_every_test(
        self, owned: dict[int, list[str]], sole: OwnerFound | None,
    ) -> None:
        tests = {'bare': BARE, 'other': FailingTest(None, 'tests/y.py::u')}
        client = _IndexClient()
        for task_id, names in owned.items():
            client.own(task_id, [tests[name] for name in names])

        found = _find(client, *tests.values())

        assert isinstance(found, OpenOwners)
        assert found.sole_owner(tests.values()) == sole


class TestRecordSighting:
    def test_one_additive_write_of_the_keys_and_the_sighting(self) -> None:
        client = _IndexClient()

        recorded = asyncio.run(record_sighting(client, '9001', [QUALIFIED], Filer.MAIN_HEALTH))

        assert recorded is True
        assert client.writes == [('9001', {
            FAILING_TEST_KEYS: ['orchestrator::tests/x.py::t', 'tests/x.py::t'],
            FAILING_TEST_SIGHTINGS: [{'filer': 'main_health', 'test': 'orchestrator::tests/x.py::t'}],
        }, True)]

    def test_a_failed_write_is_logged_and_reported_false(self, caplog: pytest.LogCaptureFixture) -> None:
        client = _IndexClient()
        client.write_error = ValueError('store unavailable')

        with caplog.at_level(logging.WARNING):
            recorded = asyncio.run(record_sighting(client, '9001', [BARE], Filer.FLAKE_LEDGER))

        assert recorded is False
        assert 'store unavailable' in caplog.text

    def test_a_raising_write_is_reported_false(self) -> None:
        client = _IndexClient()
        client.raises = True

        assert asyncio.run(record_sighting(client, '9001', [BARE], Filer.OFFLINE_LANE)) is False
