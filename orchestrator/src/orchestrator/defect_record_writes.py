"""Delivers defect-record events to the task store through declare_defect / record_defect_outcome; never raises.

``plans/defect-tests-prd.md`` decisions 7 and 16: a declare event goes to
``declare_defect``, an outcome event to ``record_defect_outcome`` with its ref.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from shared.defects import (
    Declare,
    DeclareClosure,
    DeclareRetirement,
    Proof,
    Rule,
    Sighting,
)
from shared.mcp_envelope import parse_tool_result, write_failure_reason

logger = logging.getLogger(__name__)

DECLARE_DEFECT_TOOL = 'declare_defect'
RECORD_DEFECT_OUTCOME_TOOL = 'record_defect_outcome'

#: The ``event`` a refused or undeliverable defect-record write is logged under.
DEFECT_WRITE_FAILED_FACT = 'review_defect_write_failed'

DefectRecordEvent = Declare | DeclareClosure | DeclareRetirement | Sighting | Proof | Rule
DefectToolDispatch = Callable[[str, dict], Awaitable[dict]]

_TOOL_BY_EVENT: Mapping[type[DefectRecordEvent], str] = {
    Declare: DECLARE_DEFECT_TOOL,
    DeclareClosure: DECLARE_DEFECT_TOOL,
    DeclareRetirement: DECLARE_DEFECT_TOOL,
    Sighting: DECLARE_DEFECT_TOOL,
    Proof: RECORD_DEFECT_OUTCOME_TOOL,
    Rule: RECORD_DEFECT_OUTCOME_TOOL,
}


@dataclass(frozen=True)
class DefectWrite:
    """One event's delivery: the tool it went to, its ref, and why it did not land (None if it did)."""

    tool: str
    ref: str
    failure: str | None


def _arguments(project_root: str, task_id: str, event: DefectRecordEvent) -> dict[str, Any]:
    arguments: dict[str, Any] = {'project_root': project_root, 'task_id': task_id}
    if _TOOL_BY_EVENT[type(event)] == RECORD_DEFECT_OUTCOME_TOOL:
        arguments['ref'] = event.ref
    arguments['event'] = event.model_dump(mode='json')
    return arguments


def _failure_of(body: object) -> str | None:
    reply, envelope_error = parse_tool_result(body, None, dict)
    if envelope_error is not None:
        return f'reply was not a tool result: {envelope_error}'
    return write_failure_reason(reply)


async def _send_one(
    dispatch: DefectToolDispatch, project_root: str, task_id: str, event: DefectRecordEvent,
) -> DefectWrite:
    tool = _TOOL_BY_EVENT[type(event)]
    try:
        body = await dispatch(tool, _arguments(project_root, task_id, event))
    except Exception as exc:
        failure: str | None = f'{type(exc).__name__}: {exc}'
    else:
        failure = _failure_of(body)
    return DefectWrite(tool=tool, ref=event.ref, failure=failure)


async def send_defect_events(
    dispatch: DefectToolDispatch,
    *,
    project_root: str,
    task_id: str,
    events: Sequence[DefectRecordEvent],
) -> tuple[DefectWrite, ...]:
    """Send each event through its defect-record tool, in order; never raises.

    A write that fails is logged once and does not stop the events after it.
    """
    writes: list[DefectWrite] = []
    for event in events:
        write = await _send_one(dispatch, project_root, task_id, event)
        if write.failure is not None:
            logger.warning(
                'Task %s: %s for %s did not land: %s',
                task_id, write.tool, write.ref, write.failure,
                extra={
                    'event': DEFECT_WRITE_FAILED_FACT,
                    'task_id': task_id,
                    'tool': write.tool,
                    'ref': write.ref,
                    'failure': write.failure,
                },
            )
        writes.append(write)
    return tuple(writes)
