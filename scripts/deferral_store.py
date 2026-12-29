"""The deferral scripts' typed boundaries: fused-memory's task tools, and a project's escalation server.

Each reply is parsed here into a frozen value. On the task boundary
(:class:`DeferralStore`) anything that is not a usable answer raises
StoreUnreachable, which never means "none" (INV-11). On the escalation
boundary (:class:`EscalationReader`) an unusable answer reads as unread
(None) instead, so an escalation outage leaves a hold unknown and never makes
the project unreadable. Contract: plans/deferral-flip-condition-prd.md §9 ε
and §13 η.
"""

from __future__ import annotations

import argparse
import functools
import logging
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final, TypeVar

import _checkout as _checkout
import mcp_servers
from mcp_servers import StoreUnreachable
from shared.project_layout import tasks_db
from shared.task_deferral import (
    Deferral,
    DeferralInvalidReason,
    DeferralRefusalCode,
    DeferralRequest,
    EscalationState,
    InvalidRecord,
    escalation_state_of,
    parse_record,
)
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_statuses import TaskStatus

__all__ = [
    'DEFERRAL_KEY',
    'ECHO_UNPARSEABLE',
    'Changed',
    'DeferralStore',
    'EscalationReader',
    'RecordHit',
    'Refused',
    'RestampOutcome',
    'Stamped',
    'StoreUnreachable',
    'TaskRow',
    'Unechoed',
    'known_project',
    'store_from_args',
]

DEFERRAL_KEY: Final = 'deferral'
FIND_PAGE_SIZE: Final = 100
FIND_MAX_PAGES: Final = 200
ECHO_UNPARSEABLE: Final = 'echo_unparseable'
_SHOWN_CHARS: Final = 200

_Parsed = TypeVar('_Parsed')
logger = logging.getLogger(__name__)

# The escalation server's not-found answer, word for word:
# escalation/src/escalation/server.py::get_escalation
ESCALATION_NOT_FOUND_TEXT: Final = 'Escalation {escalation_id} not found'


def _shown(value: object) -> str:
    text = repr(value)
    return text if len(text) <= _SHOWN_CHARS else f'{text[:_SHOWN_CHARS]}…'


def _task_id(value: object) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value)
    raise ValueError(f'id {_shown(value)} is not a task id')


def _title(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError(f'title {_shown(value)} is not a string')
    return value


def _status(value: object) -> TaskStatus:
    try:
        return TaskStatus(value)
    except ValueError:
        raise ValueError(f'status {_shown(value)} is not a task status') from None


def _mapping(value: object, what: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f'{what} {_shown(value)} is not an object')
    return value


def _list(value: object, what: str) -> list[Any]:
    if not isinstance(value, list):
        raise ValueError(f'{what} {_shown(value)} is not a list')
    return value


@dataclass(frozen=True)
class TaskRow:
    """A task row as read over MCP; metadata None means its wire value was unreadable."""

    task_id: int
    title: str
    status: TaskStatus
    metadata: Mapping[str, Any] | None

    @classmethod
    def from_wire(cls, row: Mapping[str, Any]) -> TaskRow:
        metadata = coerce_task_metadata(row.get('metadata'))
        return cls(
            task_id=_task_id(row.get('id')),
            title=_title(row.get('title')),
            status=_status(row.get('status')),
            metadata=None if metadata is None else MappingProxyType(dict(metadata)),
        )

    @property
    def deferral(self) -> Deferral | InvalidRecord | None:
        if self.metadata is None:
            return InvalidRecord('metadata is not a JSON object')
        return parse_record(self.metadata.get(DEFERRAL_KEY))


@dataclass(frozen=True)
class RecordHit:
    task_id: int
    status: TaskStatus
    title: str


@dataclass(frozen=True)
class _FindPage:
    hits: tuple[RecordHit, ...]
    has_more: bool


def _parse_deferred_rows(reply: Mapping[str, Any]) -> tuple[TaskRow, ...]:
    rows = tuple(TaskRow.from_wire(_mapping(row, 'task row')) for row in _list(reply.get('tasks'), 'tasks'))
    not_deferred = [row.task_id for row in rows if row.status is not TaskStatus.DEFERRED]
    if not_deferred:
        raise ValueError(f'a deferred-only read answered rows that are not deferred: {not_deferred}')
    return rows


def _parse_hit(row: Mapping[str, Any]) -> RecordHit:
    return RecordHit(
        task_id=_task_id(row.get('task_id')), status=_status(row.get('status')), title=_title(row.get('title'))
    )


def _parse_find_page(reply: Mapping[str, Any]) -> _FindPage:
    hits = tuple(_parse_hit(_mapping(row, 'result row')) for row in _list(reply.get('results'), 'results'))
    has_more = _mapping(reply.get('pagination'), 'pagination').get('has_more')
    if not isinstance(has_more, bool):
        raise ValueError(f'pagination.has_more {_shown(has_more)} is not a bool')
    if has_more and not hits:
        raise ValueError('pagination.has_more is true on a page that returned nothing')
    return _FindPage(hits, has_more)


def _parse_statuses(reply: Mapping[str, Any]) -> Mapping[int, TaskStatus]:
    statuses = _mapping(reply.get('statuses'), 'statuses')
    return MappingProxyType({_task_id(task_id): _status(status) for task_id, status in statuses.items()})


@dataclass(frozen=True)
class Stamped:
    record: Deferral


@dataclass(frozen=True)
class Refused:
    """A refused re-stamp: a DeferralRefusalCode, ECHO_UNPARSEABLE, or the server's own error text."""

    code: str
    reason_code: DeferralInvalidReason | None = None
    field: str | None = None
    value: object = None


@dataclass(frozen=True)
class Changed:
    """The row moved between the read and the write; it was left as the other writer put it."""

    current_status: str | None
    current_stamped_at: str | None


@dataclass(frozen=True)
class Unechoed:
    """A success that did not echo the record: the server predates the deferral gate."""

    reply: Mapping[str, Any]


RestampOutcome = Stamped | Refused | Changed | Unechoed


def _optional_text(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _invalid_reason(value: object) -> DeferralInvalidReason | None:
    try:
        return DeferralInvalidReason(value)
    except ValueError:
        return None


def _refusal(reply: Mapping[str, Any], error: str) -> Refused | Changed:
    if error == DeferralRefusalCode.CHANGED:
        return Changed(
            current_status=_optional_text(reply.get('current_status')),
            current_stamped_at=_optional_text(reply.get('current_stamped_at')),
        )
    if error == DeferralRefusalCode.INVALID:
        return Refused(
            code=DeferralRefusalCode.INVALID,
            reason_code=_invalid_reason(reply.get('reason_code')),
            field=_optional_text(reply.get('field')),
            value=reply.get('value'),
        )
    return Refused(code=error)


def _restamp_outcome(reply: Mapping[str, Any]) -> RestampOutcome:
    error = reply.get('error')
    if error is not None or reply.get('success') is False:
        return _refusal(reply, str(error))
    if DEFERRAL_KEY not in reply:
        return Unechoed(MappingProxyType(dict(reply)))
    record = parse_record(reply[DEFERRAL_KEY])
    if record is None or isinstance(record, InvalidRecord):
        return Refused(code=ECHO_UNPARSEABLE, value=reply[DEFERRAL_KEY])
    return Stamped(record)


def _root_argument(root: Path) -> str:
    if not root.is_absolute():
        raise ValueError(f'project root {root} is not absolute')
    return str(root)


@dataclass(frozen=True)
class DeferralStore:
    """The deferral reads over the fused-memory MCP server at the base *url*, posting
    through ``post(url, tool_name, arguments, *, timeout)``."""

    url: str
    post: mcp_servers.Post
    call_timeout_secs: float = 30.0

    def _post(self, tool: str, arguments: dict[str, Any], parse: Callable[[Any], _Parsed]) -> _Parsed:
        return mcp_servers.store_reply(self.post, self.url, tool, arguments, parse, timeout=self.call_timeout_secs)

    def _call(self, tool: str, arguments: dict[str, Any], parse: Callable[[Mapping[str, Any]], _Parsed]) -> _Parsed:
        return mcp_servers.store_answer(self.post, self.url, tool, arguments, parse, timeout=self.call_timeout_secs)

    def deferred_rows(self, root: Path) -> tuple[TaskRow, ...]:
        arguments = {'project_root': _root_argument(root), 'statuses': [TaskStatus.DEFERRED.value]}
        return self._call('get_tasks', arguments, _parse_deferred_rows)

    def rows_with_record(self, root: Path) -> tuple[RecordHit, ...]:
        """Every row carrying a ``deferral`` key, in any status."""
        project_root = _root_argument(root)
        hits: list[RecordHit] = []
        for _ in range(FIND_MAX_PAGES):
            arguments = {'project_root': project_root, 'key': DEFERRAL_KEY, 'limit': FIND_PAGE_SIZE, 'offset': len(hits)}
            page = self._call('find_tasks_by_metadata', arguments, _parse_find_page)
            hits.extend(page.hits)
            if not page.has_more:
                return tuple(hits)
        raise StoreUnreachable(f'find_tasks_by_metadata for {project_root}: still has_more after {FIND_MAX_PAGES} pages')

    def statuses(self, root: Path, ids: Iterable[int]) -> Mapping[int, TaskStatus]:
        """Each found id's status; an id the store does not hold is absent."""
        project_root = _root_argument(root)
        wanted = sorted(set(ids))
        if not wanted:
            return MappingProxyType({})
        arguments = {'project_root': project_root, 'ids': [str(task_id) for task_id in wanted]}
        return self._call('get_statuses', arguments, _parse_statuses)


    def restamp(self, root: Path, task_id: int, request: DeferralRequest, *, agent_id: str) -> RestampOutcome:
        """A guarded re-stamp of an unrecorded deferred row: ``restamp_only``, expecting no record."""
        arguments = {
            'project_root': _root_argument(root),
            'id': str(task_id),
            'status': TaskStatus.DEFERRED.value,
            'deferral': request.model_dump(mode='json', exclude_none=True),
            'restamp_only': True,
            'agent_id': agent_id,
        }
        return self._post('set_task_status', arguments, lambda reply: _restamp_outcome(_mapping(reply, 'reply')))


def _escalation_state(escalation_id: str, reply: object) -> EscalationState | None:
    if not isinstance(reply, Mapping):
        return None
    status = reply.get('status')
    if isinstance(status, str):
        return escalation_state_of(status)
    if reply.get('error') == ESCALATION_NOT_FOUND_TEXT.format(escalation_id=escalation_id):
        return EscalationState.NOT_FOUND
    return None


@dataclass(frozen=True)
class EscalationReader:
    """The until_escalation holds' escalations, read from one project's escalation MCP server.

    Nothing here is a store failure: any reply that is not a status or the exact
    not-found answer reads as unread (None), so an escalation outage never makes
    a project unreadable. The first call that raises ends the read: the ids
    after it read unread without being asked, so a hung server costs one
    timeout per project, not one per hold.
    """

    url: str
    post: mcp_servers.Post
    call_timeout_secs: float = 30.0

    def states(self, root: Path, ids: Iterable[str]) -> Mapping[str, EscalationState | None]:
        """Each escalation in *ids* as a hold reads it; None where the server gave no usable answer."""
        project_root = _root_argument(root)
        asked = list(ids)
        states: dict[str, EscalationState | None] = dict.fromkeys(asked)
        for position, escalation_id in enumerate(asked):
            arguments = {'escalation_id': escalation_id, 'project_root': project_root}
            try:
                reply = self.post(self.url, 'get_escalation', arguments, timeout=self.call_timeout_secs)
            except Exception as exc:
                logger.warning(
                    'get_escalation %s for %s raised %s: %s; %d later escalation(s) read unread unasked',
                    escalation_id, project_root, type(exc).__name__, exc, len(asked) - position - 1,
                )
                break
            states[escalation_id] = _escalation_state(escalation_id, reply)
            if states[escalation_id] is None:
                logger.warning(
                    'get_escalation %s for %s answered no status: %s', escalation_id, project_root, _shown(reply)
                )
        return MappingProxyType(states)


def known_project(root: Path) -> bool:
    """Whether *root* holds a task store; checked locally, before the server can answer an empty one."""
    return tasks_db(root).is_file()


def store_from_args(args: argparse.Namespace) -> DeferralStore:
    return DeferralStore(
        url=mcp_servers.fused_memory_url(override=args.fused_memory_url).rstrip('/'),
        post=functools.partial(mcp_servers.call_tool, client_name='deferral-store'),
    )
