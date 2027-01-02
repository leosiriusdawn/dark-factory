"""Project the live ``get_merge_queue`` reply into the "Verifying now" reading.

One purpose: :func:`project_verifying_now` turns ONE orchestrator
``get_merge_queue`` reply into the merge verifies running now, each with the
chain it is building, plus any reserved chain no verify row carries
(PRD ``plans/merge-chain-visibility-prd.md`` D18, D20, §8.3). It is pure: the
probe that holds the reply stamps the result as a Datum
(``dashboard/src/dashboard/data/merge_queue.py::project_live_queue``), so this
module holds no Datum, reads no clock and imports nothing from
``merge_queue.py``.

The reply keys it reads, and who writes them:

- ``restart_drain.verifies_in_flight[].{task_id, host, kind, started_ts,
  deadline_ts}`` —
  ``orchestrator/src/orchestrator/merge_lane/host_health.py::VerifyInFlight.to_wire``
  (task 5371; a reply with no ``restart_drain`` predates it);
- ``chain_reservations[].{owner_task_id, link_task_ids, tip, seconds_left}`` —
  ``orchestrator/src/orchestrator/merge_lane/chain_reservation.py::ChainReservations.snapshot``;
- ``entries[].{task_id, verify_base.main_sha}`` —
  ``orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._infl_census_entry``
  (``verify_base`` is null on every entry not in flight).

It reads them as a boundary parser: every key goes through one set of typed
readers, and a missing key or a value of the wrong type raises
:class:`ReplyUnreadable` naming the key path and the value. A malformed reply
is a broken orchestrator contract, so the honest reading is ``unknown`` with
that reason rather than a partial panel. The committed live-wire fixture
``shared/tests/fixtures/merge_queue_snapshot_chain.json`` (D23) is checked by
running this parser over it (``dashboard/tests/test_merge_chains_data.py``).

Everything is keyed by TASK id within the one reply (D18): a link is ``live``
when some ``entries[]`` row names its task, so a duplicate live request for the
task hides a decided link. Task 10761 (γ) replaces :class:`LinkFlag` with the
ledger's ``decided``.
"""

from __future__ import annotations

import enum
import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

FINALIZING_KIND = 'finalizing'
"""The verify kind of an owner that is landing its chain.

``orchestrator/src/orchestrator/merge_lane/host_health.py::VerifyInFlightKind.FINALIZING``.
"""

PREDATES_RESTART_DRAIN = (
    'orchestrator predates task 5371: its get_merge_queue reply has no restart_drain'
)


class LinkFlag(enum.StrEnum):
    """What one reply says about a reserved link task (D18).

    ``LIVE``: an ``entries[]`` row names the task. ``NO_LIVE_REQUEST``: none
    does — its request was decided (cancelled) while chained. ``LANDING``: none
    does, and the chain's owner is finalizing, so the link is landing with it.
    """

    LIVE = 'live'
    NO_LIVE_REQUEST = 'no_live_request'
    LANDING = 'landing'


@dataclass(frozen=True, slots=True)
class ChainLink:
    task_id: str
    flag: LinkFlag

    def to_wire(self) -> dict[str, object]:
        return {'task_id': self.task_id, 'flag': self.flag.value}


@dataclass(frozen=True, slots=True)
class Chain:
    """A reserved chain: its owner, its tip once built, and its links in land order."""

    owner_task_id: str
    tip: str | None
    seconds_left: float | None
    links: tuple[ChainLink, ...]

    def to_wire(self) -> dict[str, object]:
        return {
            'owner_task_id': self.owner_task_id,
            'tip': self.tip,
            'seconds_left': self.seconds_left,
            'links': [link.to_wire() for link in self.links],
        }


@dataclass(frozen=True, slots=True)
class VerifyRow:
    """One merge verify in flight, the base it verifies and the chain it builds."""

    task_id: str
    kind: str
    host: str | None
    started_at: datetime
    deadline_at: datetime
    base_main_sha: str | None
    chain: Chain | None

    def to_wire(self) -> dict[str, object]:
        return {
            'task_id': self.task_id,
            'kind': self.kind,
            'host': self.host,
            'started_at': self.started_at.isoformat(),
            'deadline_at': self.deadline_at.isoformat(),
            'base_main_sha': self.base_main_sha,
            'chain': None if self.chain is None else self.chain.to_wire(),
        }


@dataclass(frozen=True, slots=True)
class VerifyingNow:
    """The "Verifying now" reading of one reply (PRD §8.3)."""

    verifies: tuple[VerifyRow, ...]
    held_without_verify: tuple[Chain, ...]

    def to_wire(self) -> dict[str, object]:
        return {
            'verifies': [row.to_wire() for row in self.verifies],
            'held_without_verify': [chain.to_wire() for chain in self.held_without_verify],
        }


class ReplyUnreadable(ValueError):
    """The reply does not carry what the projector reads; :attr:`reason` says why."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


# ---------------------------------------------------------------------------
# Typed readers: the one mechanism every key is read through.
# ---------------------------------------------------------------------------

_UNREADABLE = 'the get_merge_queue reply is unreadable'


def _wrong(path: str, value: object, expected: str) -> ReplyUnreadable:
    return ReplyUnreadable(f'{_UNREADABLE}: {path} is {value!r}, not {expected}')


def _key(parent: Mapping[str, object], prefix: str, key: str) -> tuple[object, str]:
    path = f'{prefix}.{key}' if prefix else key
    if key not in parent:
        raise ReplyUnreadable(f'{_UNREADABLE}: {path} is missing')
    return parent[key], path


def _str_at(parent: Mapping[str, object], prefix: str, key: str) -> str:
    value, path = _key(parent, prefix, key)
    if not isinstance(value, str):
        raise _wrong(path, value, 'a string')
    return value


def _optional_str_at(parent: Mapping[str, object], prefix: str, key: str) -> str | None:
    value, path = _key(parent, prefix, key)
    if value is not None and not isinstance(value, str):
        raise _wrong(path, value, 'a string or null')
    return value


def _number(value: object, path: str, expected: str) -> float:
    """*value* as a finite float; a bool is not a number here."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise _wrong(path, value, expected)
    return float(value)


def _optional_number_at(parent: Mapping[str, object], prefix: str, key: str) -> float | None:
    value, path = _key(parent, prefix, key)
    return None if value is None else _number(value, path, 'a number or null')


def _instant_at(parent: Mapping[str, object], prefix: str, key: str) -> datetime:
    """An epoch-seconds wall-clock reading as a UTC instant."""
    value, path = _key(parent, prefix, key)
    seconds = _number(value, path, 'a number')
    try:
        return datetime.fromtimestamp(seconds, UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise _wrong(path, value, f'an epoch instant ({exc})') from exc


def _optional_mapping_at(
    parent: Mapping[str, object], prefix: str, key: str,
) -> tuple[Mapping[str, object] | None, str]:
    value, path = _key(parent, prefix, key)
    if value is not None and not isinstance(value, Mapping):
        raise _wrong(path, value, 'an object or null')
    return value, path


def _mapping_at(parent: Mapping[str, object], prefix: str, key: str) -> tuple[Mapping[str, object], str]:
    value, path = _optional_mapping_at(parent, prefix, key)
    if value is None:
        raise _wrong(path, value, 'an object')
    return value, path


def _items_at(
    parent: Mapping[str, object], prefix: str, key: str,
) -> list[tuple[Mapping[str, object], str]]:
    """Each element of a list of objects, with its own path."""
    value, path = _key(parent, prefix, key)
    if not isinstance(value, list):
        raise _wrong(path, value, 'a list')
    items = []
    for index, item in enumerate(value):
        item_path = f'{path}[{index}]'
        if not isinstance(item, Mapping):
            raise _wrong(item_path, item, 'an object')
        items.append((item, item_path))
    return items


def _strs_at(parent: Mapping[str, object], prefix: str, key: str) -> tuple[str, ...]:
    value, path = _key(parent, prefix, key)
    if not isinstance(value, list):
        raise _wrong(path, value, 'a list')
    for index, item in enumerate(value):
        if not isinstance(item, str):
            raise _wrong(f'{path}[{index}]', item, 'a string')
    return tuple(value)


# ---------------------------------------------------------------------------
# Parsed reply sections.
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Verify:
    task_id: str
    kind: str
    host: str | None
    started_at: datetime
    deadline_at: datetime


@dataclass(frozen=True, slots=True)
class _Reservation:
    owner_task_id: str
    link_task_ids: tuple[str, ...]
    tip: str | None
    seconds_left: float | None


@dataclass(frozen=True, slots=True)
class _Entries:
    """What ``entries[]`` says: the task ids it lists, and each one's verify base."""

    listed: frozenset[str]
    base_of: Mapping[str, str]


def _read_verifies(reply: Mapping[str, object]) -> list[_Verify]:
    if 'restart_drain' not in reply:
        raise ReplyUnreadable(PREDATES_RESTART_DRAIN)
    drain, drain_path = _mapping_at(reply, '', 'restart_drain')
    return [
        _Verify(
            task_id=_str_at(row, path, 'task_id'),
            kind=_str_at(row, path, 'kind'),
            host=_optional_str_at(row, path, 'host'),
            started_at=_instant_at(row, path, 'started_ts'),
            deadline_at=_instant_at(row, path, 'deadline_ts'),
        )
        for row, path in _items_at(drain, drain_path, 'verifies_in_flight')
    ]


def _read_reservations(reply: Mapping[str, object]) -> list[_Reservation]:
    return [
        _Reservation(
            owner_task_id=_str_at(row, path, 'owner_task_id'),
            link_task_ids=_strs_at(row, path, 'link_task_ids'),
            tip=_optional_str_at(row, path, 'tip'),
            seconds_left=_optional_number_at(row, path, 'seconds_left'),
        )
        for row, path in _items_at(reply, '', 'chain_reservations')
    ]


def _read_entries(reply: Mapping[str, object]) -> _Entries:
    listed: set[str] = set()
    base_of: dict[str, str] = {}
    for row, path in _items_at(reply, '', 'entries'):
        task_id = _str_at(row, path, 'task_id')
        listed.add(task_id)
        verify_base, base_path = _optional_mapping_at(row, path, 'verify_base')
        if verify_base is not None and task_id not in base_of:
            base_of[task_id] = _str_at(verify_base, base_path, 'main_sha')
    return _Entries(frozenset(listed), base_of)


# ---------------------------------------------------------------------------
# Projection.
# ---------------------------------------------------------------------------


def _flag(task_id: str, entries: _Entries, owner_kind: str | None) -> LinkFlag:
    if task_id in entries.listed:
        return LinkFlag.LIVE
    if owner_kind == FINALIZING_KIND:
        return LinkFlag.LANDING
    return LinkFlag.NO_LIVE_REQUEST


def _chain(reservation: _Reservation, entries: _Entries, owner_kind: str | None) -> Chain:
    return Chain(
        owner_task_id=reservation.owner_task_id,
        tip=reservation.tip,
        seconds_left=reservation.seconds_left,
        links=tuple(
            ChainLink(task_id, _flag(task_id, entries, owner_kind))
            for task_id in reservation.link_task_ids
        ),
    )


def _verify_row(
    verify: _Verify, entries: _Entries, reservation_of: Mapping[str, _Reservation],
) -> VerifyRow:
    reservation = reservation_of.get(verify.task_id)
    return VerifyRow(
        task_id=verify.task_id,
        kind=verify.kind,
        host=verify.host,
        started_at=verify.started_at,
        deadline_at=verify.deadline_at,
        base_main_sha=entries.base_of.get(verify.task_id),
        chain=None if reservation is None else _chain(reservation, entries, verify.kind),
    )


def project_verifying_now(reply: Mapping[str, object]) -> VerifyingNow:
    """The "Verifying now" reading of one ``get_merge_queue`` *reply*.

    Each verify in ``restart_drain.verifies_in_flight[]`` becomes a row, in
    served order, with the base main sha of the first ``entries[]`` row of its
    task that carries a ``verify_base`` and the reservation its task owns.
    Every reservation no verify row carries is listed under
    ``held_without_verify``: one whose owner has no verify, and also a second
    one a verifying task owns. Reservations are keyed by owner REQUEST id
    (``orchestrator/src/orchestrator/merge_lane/chain_reservation.py::ChainReservations``),
    so a task with two live requests can own two, and a verify row carries
    only the first; the other is listed rather than dropped.

    Raises:
        ReplyUnreadable: *reply* has no ``restart_drain`` (it predates task
            5371), or a key read here is missing or of the wrong type; the
            reason names the key path and the value.
    """
    verifies = _read_verifies(reply)
    reservations = _read_reservations(reply)
    entries = _read_entries(reply)
    reservation_of: dict[str, _Reservation] = {}
    for reservation in reservations:
        reservation_of.setdefault(reservation.owner_task_id, reservation)
    verifying = {verify.task_id for verify in verifies}
    # By identity, not equality: two reservations with equal fields are still
    # two, and only the one a verify row carries is accounted for there.
    carried = {
        id(reservation)
        for task_id, reservation in reservation_of.items()
        if task_id in verifying
    }
    return VerifyingNow(
        verifies=tuple(_verify_row(verify, entries, reservation_of) for verify in verifies),
        held_without_verify=tuple(
            _chain(reservation, entries, None)
            for reservation in reservations
            if id(reservation) not in carried
        ),
    )

