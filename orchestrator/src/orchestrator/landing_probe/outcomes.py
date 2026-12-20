"""One probe outcome per test function, read from the defect plugin's outcome file.

The file is the one ``shared/src/shared/_pytest_inject/_df_defect_plugin.py``
writes for ``--df-defect-outcomes``: one record per test node id, plus one per
collector whose collection errored. It is parsed once, at the file boundary,
into ``PluginRecord`` values; everything after works on those.

A function's cases are its own node id and every ``<id>[...]`` parametrised
case. Their outcomes map passed -> passed, failed -> failed,
error_attributed / error_unattributed -> errored, not_collected ->
could_not_collect, skipped -> skipped, and combine to the worst of
could_not_collect > errored > failed; failing those, passed if any case passed,
else skipped. The detail fields come from the first case, by node id, carrying
the chosen outcome. A function with no case record takes could_not_collect from
its nearest ancestor collector that errored (``path::A::B`` -> ``path::A`` ->
``path`` -> each parent directory), else no_result.

``read_plugin_outcomes`` reads a file and is blocking; an async caller runs it
in ``asyncio.to_thread``. Nothing here judges what an outcome means.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path, PurePosixPath
from typing import Any

from shared.defects import SideOutcome

__all__ = [
    'FunctionResult',
    'MalformedPluginOutcomes',
    'PluginRecord',
    'ProbeOutcome',
    'function_result',
    'read_plugin_outcomes',
]


class ProbeOutcome(StrEnum):
    """What one pre-edit test function did against the landed source; each member IS the stored value."""

    PASSED = 'passed'
    FAILED = 'failed'
    ERRORED = 'errored'
    COULD_NOT_COLLECT = 'could_not_collect'
    SKIPPED = 'skipped'
    NO_RESULT = 'no_result'


class MalformedPluginOutcomes(Exception):
    """The outcome file is not the shape the plugin writes."""


@dataclass(frozen=True)
class PluginRecord:
    side_outcome: SideOutcome
    exc_type: str | None
    message: str | None
    module: str | None
    symbol: str | None


@dataclass(frozen=True)
class FunctionResult:
    outcome: ProbeOutcome
    exc_type: str | None
    message: str | None
    module: str | None
    symbol: str | None


_NO_RESULT = FunctionResult(ProbeOutcome.NO_RESULT, None, None, None, None)

_BY_SIDE_OUTCOME: Mapping[SideOutcome, ProbeOutcome] = {
    SideOutcome.PASSED: ProbeOutcome.PASSED,
    SideOutcome.FAILED: ProbeOutcome.FAILED,
    SideOutcome.ERROR_ATTRIBUTED: ProbeOutcome.ERRORED,
    SideOutcome.ERROR_UNATTRIBUTED: ProbeOutcome.ERRORED,
    SideOutcome.NOT_COLLECTED: ProbeOutcome.COULD_NOT_COLLECT,
    SideOutcome.SKIPPED: ProbeOutcome.SKIPPED,
}

#: Combination order, worst first.
_PRECEDENCE = (
    ProbeOutcome.COULD_NOT_COLLECT,
    ProbeOutcome.ERRORED,
    ProbeOutcome.FAILED,
    ProbeOutcome.PASSED,
    ProbeOutcome.SKIPPED,
)

_ERRORED_COLLECTOR = frozenset({SideOutcome.ERROR_ATTRIBUTED, SideOutcome.ERROR_UNATTRIBUTED, SideOutcome.FAILED})

_DETAIL_KEYS = ('exc_type', 'message', 'module', 'symbol')


def read_plugin_outcomes(path: str | os.PathLike[str]) -> Mapping[str, PluginRecord] | None:
    """The records in the outcome file at *path*, or None when there is no file."""
    try:
        text = Path(path).read_text(encoding='utf-8')
    except FileNotFoundError:
        return None
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise MalformedPluginOutcomes(f'{path}: not JSON: {exc}') from exc
    if not isinstance(payload, dict):
        raise MalformedPluginOutcomes(f'{path}: expected a JSON object, got {type(payload).__name__}')
    return {nodeid: _parse_record(path, nodeid, raw) for nodeid, raw in payload.items()}


def _parse_record(path: str | os.PathLike[str], nodeid: str, raw: Any) -> PluginRecord:
    if not isinstance(raw, dict):
        raise MalformedPluginOutcomes(f'{path}: record {nodeid!r} is not an object')
    try:
        side_outcome = SideOutcome(raw.get('side_outcome'))
    except ValueError as exc:
        raise MalformedPluginOutcomes(
            f'{path}: record {nodeid!r} has unknown side_outcome {raw.get("side_outcome")!r}'
        ) from exc
    details: dict[str, str | None] = {}
    for key in _DETAIL_KEYS:
        value = raw.get(key)
        if value is not None and not isinstance(value, str):
            raise MalformedPluginOutcomes(f'{path}: record {nodeid!r} has a non-string {key}')
        details[key] = value
    return PluginRecord(side_outcome=side_outcome, **details)


def function_result(function_nodeid: str, records: Mapping[str, PluginRecord]) -> FunctionResult:
    """The outcome of the test function *function_nodeid* (parameter-free) in *records*."""
    case_prefix = function_nodeid + '['
    cases = sorted(
        (nodeid, record)
        for nodeid, record in records.items()
        if nodeid == function_nodeid or nodeid.startswith(case_prefix)
    )
    if cases:
        by_outcome = [(_BY_SIDE_OUTCOME[record.side_outcome], record) for _, record in cases]
        for outcome in _PRECEDENCE:
            for case_outcome, record in by_outcome:
                if case_outcome is outcome:
                    return _from_record(outcome, record)
    for ancestor in _ancestors(function_nodeid):
        record = records.get(ancestor)
        if record is not None and record.side_outcome in _ERRORED_COLLECTOR:
            return _from_record(ProbeOutcome.COULD_NOT_COLLECT, record)
    return _NO_RESULT


def _from_record(outcome: ProbeOutcome, record: PluginRecord) -> FunctionResult:
    return FunctionResult(outcome, record.exc_type, record.message, record.module, record.symbol)


def _ancestors(function_nodeid: str) -> list[str]:
    parts = function_nodeid.split('::')
    ancestors = ['::'.join(parts[:end]) for end in range(len(parts) - 1, 0, -1)]
    ancestors.extend(str(parent) for parent in PurePosixPath(parts[0]).parents if str(parent) != '.')
    return ancestors
