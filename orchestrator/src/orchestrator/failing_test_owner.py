"""One owner task per failing test, whichever filer met the failure first.

The task store is the index.  Every filer (the flake ledger, the main-health fix
filer, the offline lane) stamps ``metadata.failing_test_keys`` on a task it files,
and asks :func:`find_open_owners` before filing; an open hit is adopted, and the
adopter folds its sighting onto it with :func:`record_sighting`.

A test is keyed by its function (the node cut at its parametrize ``[``), bare and,
when its member is known, ``member::function``.  An owner is accepted for a test
when it holds the test's qualified key, or its bare key unless it qualifies the
same function under another member; the lowest open task id wins.  A filer that
adopts ONE owner for several tests takes only their :meth:`OpenOwners.sole_owner`, so
no task becomes the owner of a test it never met.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from shared.task_statuses import OwnerLiveness, TaskStatus, owner_liveness

logger = logging.getLogger(__name__)

FAILING_TEST_KEYS = 'failing_test_keys'
FAILING_TEST_SIGHTINGS = 'failing_test_sightings'
MEMBER_SEPARATOR = '::'
MAX_OWNED_TESTS = 50

OPEN_STATUSES: tuple[str, ...] = tuple(sorted(
    status.value for status in TaskStatus if owner_liveness(status) is OwnerLiveness.OPEN
))


class Filer(StrEnum):
    """Who met the failure: the writer named in a sighting."""

    FLAKE_LEDGER = 'flake_ledger'
    MAIN_HEALTH = 'main_health'
    OFFLINE_LANE = 'offline_lane'


@dataclass(frozen=True)
class FailingTest:
    """A failing test: its workspace member when known, and its node id within it."""

    member: str | None
    node: str

    @classmethod
    def parse(cls, text: str) -> FailingTest:
        """``member::node`` when the first segment is a member name, else a bare node."""
        member, separator, rest = text.partition(MEMBER_SEPARATOR)
        if separator and member and rest and not member.endswith('.py'):
            return cls(member, rest)
        return cls(None, text)

    def __str__(self) -> str:
        return self.node if self.member is None else f'{self.member}{MEMBER_SEPARATOR}{self.node}'

    @property
    def function_key(self) -> str:
        return self.node.partition('[')[0]

    @property
    def qualified_key(self) -> str | None:
        return None if self.member is None else f'{self.member}{MEMBER_SEPARATOR}{self.function_key}'

    @property
    def index_keys(self) -> tuple[str, ...]:
        qualified = self.qualified_key
        return (self.function_key,) if qualified is None else (self.function_key, qualified)


def failing_tests_of_verify(
    ids: Sequence[str] | None, by_module: Mapping[str, Sequence[str]] | None,
) -> tuple[FailingTest, ...]:
    """A verify's failing tests, member-attributed when it attributed them by module."""
    if by_module:
        return tuple(FailingTest(member, node) for member, nodes in by_module.items() for node in nodes)
    return tuple(FailingTest(None, node) for node in ids or ())


def _owned(tests: Iterable[FailingTest]) -> list[FailingTest]:
    return list(dict.fromkeys(tests))[:MAX_OWNED_TESTS]


def _keys(tests: Iterable[FailingTest]) -> list[str]:
    return sorted({key for test in _owned(tests) for key in test.index_keys})


def owner_metadata(tests: Iterable[FailingTest]) -> dict[str, list[str]]:
    """The metadata slice a filer stamps on a task it files for *tests*; none for no tests."""
    keys = _keys(tests)
    return {FAILING_TEST_KEYS: keys} if keys else {}


class OwnerIndexClient(Protocol):
    """The task-store seam the index reads and writes through."""

    async def find_tasks_by_metadata(
        self, key: str, value: str | None, statuses: Sequence[str], *, include_value: bool = False,
    ) -> tuple[list[dict], Exception | None]: ...

    async def merge_task_metadata(
        self, task_id: str, metadata: dict, *, additive: bool,
    ) -> Exception | None: ...


@dataclass(frozen=True)
class OwnerFound:
    task_id: str
    status: str


@dataclass(frozen=True)
class LookupFailed:
    reason: str
    cause: Exception | None = None


def _id_order(owner: OwnerFound) -> tuple[int, str]:
    return (int(owner.task_id), '') if owner.task_id.isdigit() else (1 << 62, owner.task_id)


@dataclass(frozen=True)
class OpenOwners:
    by_test: Mapping[FailingTest, OwnerFound]

    def first(self) -> OwnerFound | None:
        return min(self.by_test.values(), key=_id_order, default=None)

    def sole_owner(self, tests: Iterable[FailingTest]) -> OwnerFound | None:
        """The one owner the index names for every one of *tests*, or ``None`` when any
        test is unowned or two tests have different owners."""
        owners = {self.by_test.get(test) for test in tests}
        if len(owners) != 1 or None in owners:
            return None
        (owner,) = owners
        return owner


def _held_keys(row: Mapping[str, object]) -> frozenset[str] | None:
    value = row.get('matched_value')
    if not isinstance(value, list) or not all(isinstance(key, str) for key in value):
        return None
    return frozenset(value)


def _accepts(held: frozenset[str], test: FailingTest) -> bool:
    if test.qualified_key in held:
        return True
    if test.function_key not in held:
        return False
    return test.member is None or not any(_qualifies_elsewhere(key, test) for key in held)


def _qualifies_elsewhere(key: str, test: FailingTest) -> bool:
    other = FailingTest.parse(key)
    return other.member not in (None, test.member) and other.node == test.function_key


def match_owners(rows: Iterable[Mapping[str, object]], tests: Iterable[FailingTest]) -> OpenOwners:
    """The lowest-id row accepting each of *tests*; rows with an unreadable value are skipped."""
    candidates = [
        (OwnerFound(str(row['task_id']), str(row.get('status'))), held)
        for row in rows if (held := _held_keys(row)) is not None
    ]
    candidates.sort(key=lambda candidate: _id_order(candidate[0]))
    by_test: dict[FailingTest, OwnerFound] = {}
    for test in tests:
        owner = next((owner for owner, held in candidates if _accepts(held, test)), None)
        if owner is not None:
            by_test[test] = owner
    return OpenOwners(by_test)


async def find_open_owners(
    client: OwnerIndexClient, tests: Sequence[FailingTest],
) -> OpenOwners | LookupFailed:
    """The open owner of each of *tests*, from ONE presence lookup.  Never raises."""
    if not tests:
        return OpenOwners({})
    try:
        rows, error = await client.find_tasks_by_metadata(
            FAILING_TEST_KEYS, None, OPEN_STATUSES, include_value=True,
        )
    except Exception as exc:
        return LookupFailed(f'owner lookup raised: {exc!r}', exc)
    if error is not None:
        return LookupFailed(f'owner lookup failed: {error}', error)
    return match_owners(rows, tests)


async def record_sighting(
    client: OwnerIndexClient, task_id: str, tests: Sequence[FailingTest], filer: Filer,
) -> bool:
    """Fold *filer*'s sighting of *tests* onto owner *task_id*.  Never raises."""
    metadata = {
        FAILING_TEST_KEYS: _keys(tests),
        FAILING_TEST_SIGHTINGS: [{'filer': filer.value, 'test': str(test)} for test in _owned(tests)],
    }
    try:
        error = await client.merge_task_metadata(task_id, metadata, additive=True)
    except Exception as exc:
        error = exc
    if error is not None:
        logger.warning(
            'failing-test owner: could not record the %s sighting on task %s: %s',
            filer.value, task_id, error,
        )
        return False
    return True
