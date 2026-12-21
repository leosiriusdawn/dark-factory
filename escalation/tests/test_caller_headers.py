"""The C6 seam: the watcher wire contract and its one header reader.

``escalation/src/escalation/models.py`` is the one home of the capability
header names, the supervised watcher's identity and ``read_caller_headers``,
the only code that reads those headers off a request (PRD
``plans/review-all-s3-escalation-server-and-queue-boundary-prd.md`` §κ, C6).

This module also holds the ONE independent restatement of the external wire
values. Deployed MCP configs and archived ``resolved_by`` values spell them, so
a rename must fail loudly here rather than follow the constant silently.
"""

from __future__ import annotations

import dataclasses

import pytest

from escalation.models import (
    IDENTITY_HEADER,
    LEVELS_HEADER,
    WATCHER_AUTO_IDENTITY,
    CallerHeaders,
    read_caller_headers,
)


def test_wire_values_are_pinned() -> None:
    """The external wire values, restated independently of the constants."""
    assert LEVELS_HEADER == 'X-Escalation-Levels'
    assert IDENTITY_HEADER == 'X-Escalation-Identity'
    assert WATCHER_AUTO_IDENTITY == 'orchestrator-escalation-watcher-auto'


def test_no_headers_reads_as_none() -> None:
    assert read_caller_headers({}) == CallerHeaders(levels_raw=None, identity=None)


def test_lowercased_names_are_read_verbatim() -> None:
    """fastmcp delivers lower-cased names; the levels value stays unparsed."""
    headers = {
        LEVELS_HEADER.lower(): '2, 0',
        IDENTITY_HEADER.lower(): 'agent:probe',
    }
    assert read_caller_headers(headers) == CallerHeaders(
        levels_raw='2, 0', identity='agent:probe',
    )


def test_empty_values_stay_empty_not_none() -> None:
    """``''`` is a sent header, distinct from an omitted one (stamp_triage)."""
    headers = {LEVELS_HEADER.lower(): '', IDENTITY_HEADER.lower(): ''}
    assert read_caller_headers(headers) == CallerHeaders(levels_raw='', identity='')


def test_unrelated_headers_are_ignored() -> None:
    assert read_caller_headers({'x-escalation-project': 'df'}) == CallerHeaders(
        levels_raw=None, identity=None,
    )


def test_caller_headers_is_frozen() -> None:
    caller = CallerHeaders(levels_raw='0', identity='agent:probe')
    field = 'identity'
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(caller, field, 'agent:other')
