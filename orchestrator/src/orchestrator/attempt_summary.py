"""A verify's per-module attempt summary records, carried from a runner to the dispatcher.

On a task verify, ``orchestrator/src/orchestrator/verify.py::run_verification``
builds one census-shaped record per module
(``orchestrator/src/orchestrator/verify.py::_build_summary_payload``). A
runner writes that record only into its throwaway worktree, so it travels as
the wire field ``VerifyResult.attempt_summaries`` (an :class:`AttemptSummary`
per module) for the dispatcher to archive where
``scripts/verify_budget_census.py`` reads it (task 14087).

Imports the standard library only, never ``orchestrator.verify``, so verify
imports it without a cycle.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

__all__ = ['AttemptSummary', 'attempt_summaries_from_wire']

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class AttemptSummary:
    """One module's attempt summary record, under the module that ran it."""

    module_prefix: str | None
    record: dict[str, Any]

    def to_wire(self) -> dict[str, object]:
        """Plain JSON values, shaped as ``dataclasses.asdict`` shapes them."""
        return {'module_prefix': self.module_prefix, 'record': dict(self.record)}

    @classmethod
    def from_wire(cls, raw: object) -> AttemptSummary:
        """The summary :meth:`to_wire` shaped as *raw*; TypeError or ValueError naming the field it refuses."""
        if not isinstance(raw, Mapping):
            raise TypeError(f'attempt summary = {raw!r}: expected a mapping')
        module_prefix = _present(raw, 'module_prefix')
        if module_prefix is not None and not isinstance(module_prefix, str):
            raise TypeError(f'attempt summary.module_prefix = {module_prefix!r}: expected a string or null')
        record = _present(raw, 'record')
        if not isinstance(record, Mapping):
            raise TypeError(f'attempt summary.record = {record!r}: expected a JSON object')
        return cls(module_prefix=module_prefix, record=dict(record))


def attempt_summaries_from_wire(raw: object) -> tuple[AttemptSummary, ...] | None:
    """The summaries *raw* encodes; None, with one warning, when it is malformed.

    Never raises: a raise out of ``verify_runner.result_from_dict`` becomes a
    ``RunnerUnavailable`` and costs a whole local re-verify, which a bad
    cost record is not worth (``leg_timings.case_timings_from_wire``'s rule).
    """
    try:
        # A tuple too: ``verify_runner.result_to_dict`` (``dataclasses.asdict``) keeps
        # the field's tuple, and only JSON turns it into a list.
        if not isinstance(raw, list | tuple):
            raise TypeError(f'expected a list of attempt summaries, got {raw!r}')
        return tuple(AttemptSummary.from_wire(summary) for summary in raw)
    except (TypeError, ValueError) as exc:
        logger.warning(
            'attempt_summary: dropped malformed attempt_summaries from the wire: %s: %s', type(exc).__name__, exc,
        )
        return None


def _present(raw: Mapping[str, object], key: str) -> object:
    if key not in raw:
        raise ValueError(f'attempt summary.{key} is missing')
    return raw[key]
