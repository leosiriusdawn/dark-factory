"""The records a boundary guard's middleware hands its markup escalation sink.

One copy of each record's shape for every suite that drives a sink, an outbox
or a relay with them, so a change to what the middleware emits is one edit
here.
"""

from __future__ import annotations

from typing import Any

from shared.mcp_markup_middleware import (
    MARKUP_STORM_ERROR_TYPE,
    MARKUP_UNREPAIRABLE_ERROR_TYPE,
)


def residue_record(
    raw_value: str,
    *,
    error_type: str = MARKUP_UNREPAIRABLE_ERROR_TYPE,
    tool: str = 'add_design_decision',
    field: str = 'decision',
) -> dict[str, Any]:
    """A residue carrying only what a sink reads to file and account for it."""
    return {'error_type': error_type, 'tool': tool, 'field': field, 'raw_value': raw_value}


def declared_residue_record(raw_value: str, matched_pattern: str) -> dict[str, Any]:
    """A refusal's residue as the middleware declares it, routing keys included."""
    return {
        **residue_record(raw_value),
        'category': 'mcp_markup_residue',
        'owner': 'l2-escalation-watcher',
        'level': 2,
        'matched_pattern': matched_pattern,
        'agent_id': None,
        'project': None,
        'summary': 'Unrepairable MCP envelope markup in add_design_decision.decision',
        'suggested_action': 'Recover the raw_value.',
    }


def storm_record() -> dict[str, Any]:
    """A burst alarm: seven repaired calls against a threshold of five in an hour."""
    return {
        'error_type': MARKUP_STORM_ERROR_TYPE,
        'count': 7,
        'threshold': 5,
        'window_seconds': 3600,
        'outcome': 'repaired',
        'project': None,
        'callers': [],
    }
