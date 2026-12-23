"""The C6 seam: one parse of the caller headers, and the channel a record carries.

``escalation/src/escalation/models.py`` is the one home of the capability
header names, the supervised watcher's identity and ``parse_caller_identity``,
the only parse of those headers off a request (PRD
``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε, C6, superseding
S3 κ's ``read_caller_headers``). The parse answers a frozen ``CallerIdentity``:
the asserted identity, the levels restriction and the ``CallerChannel`` the
call arrived on. ``caller_channel`` is the never-raising half that filings use.
The record side is here too: ``Escalation.filed_via`` / ``resolved_via`` /
``resolver_detail``.

This module also holds the ONE independent restatement of the external wire
values. Deployed MCP configs and archived ``resolved_by`` values spell them, so
a rename must fail loudly here rather than follow the constant silently.
``test_wire_values_are_pinned`` is the only test allowed to spell the header
names as literals; every other test builds its keys from
``LEVELS_HEADER.lower()`` / ``IDENTITY_HEADER.lower()``.
"""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

from escalation.models import (
    IDENTITY_HEADER,
    LEVELS_HEADER,
    WATCHER_AUTO_IDENTITY,
    BadCapabilityHeader,
    CallerChannel,
    CallerIdentity,
    Escalation,
    UnknownEscalationValue,
    caller_channel,
    parse_caller_identity,
)

_LEVELS = LEVELS_HEADER.lower()
_IDENTITY = IDENTITY_HEADER.lower()


def test_wire_values_are_pinned() -> None:
    """The external wire values, restated independently of the constants."""
    assert LEVELS_HEADER == 'X-Escalation-Levels'
    assert IDENTITY_HEADER == 'X-Escalation-Identity'
    assert WATCHER_AUTO_IDENTITY == 'orchestrator-escalation-watcher-auto'


# ---------------------------------------------------------------------------
# parse_caller_identity / caller_channel
# ---------------------------------------------------------------------------


def test_caller_channel_members_are_exactly_the_three_channels() -> None:
    assert {member.value for member in CallerChannel} == {
        'identified', 'unidentified', 'in_process',
    }


def test_no_headers_out_of_request_is_in_process() -> None:
    assert parse_caller_identity({}, in_request=False) == CallerIdentity(
        identity=None, levels=None, channel=CallerChannel.IN_PROCESS,
    )


def test_no_headers_in_request_is_unidentified() -> None:
    caller = parse_caller_identity({}, in_request=True)
    assert caller.channel is CallerChannel.UNIDENTIFIED
    assert caller.identity is None
    assert caller.levels is None


def test_lowercased_names_are_parsed_in_request() -> None:
    """fastmcp delivers lower-cased names; levels parse to a frozenset."""
    headers = {_LEVELS: '2, 0', _IDENTITY: 'agent:probe'}
    assert parse_caller_identity(headers, in_request=True) == CallerIdentity(
        'agent:probe', frozenset({0, 2}), CallerChannel.IDENTIFIED,
    )


def test_headers_out_of_request_keep_identity_and_levels() -> None:
    """An in-process caller still has its (monkeypatched) headers parsed."""
    headers = {_LEVELS: '2, 0', _IDENTITY: 'agent:probe'}
    assert parse_caller_identity(headers, in_request=False) == CallerIdentity(
        'agent:probe', frozenset({0, 2}), CallerChannel.IN_PROCESS,
    )


@pytest.mark.parametrize('blank', ['', '   '])
def test_empty_identity_counts_as_none(blank: str) -> None:
    """Row 18: an empty identity header counts as none."""
    caller = parse_caller_identity({_IDENTITY: blank}, in_request=True)
    assert caller.identity is None
    assert caller.channel is CallerChannel.UNIDENTIFIED


@pytest.mark.parametrize('raw', ['', ' ', '0,,1', '-1', '1.0', 'x'])
def test_malformed_levels_raise_bad_capability_header(raw: str) -> None:
    with pytest.raises(BadCapabilityHeader) as excinfo:
        parse_caller_identity({_LEVELS: raw}, in_request=True)
    exc = excinfo.value
    assert isinstance(exc, ValueError)
    assert exc.code == 'bad_capability_header'
    assert LEVELS_HEADER in str(exc)
    assert repr(raw) in str(exc)


def test_unrelated_headers_are_ignored() -> None:
    caller = parse_caller_identity({'x-escalation-project': 'df'}, in_request=True)
    assert caller == CallerIdentity(None, None, CallerChannel.UNIDENTIFIED)


def test_caller_identity_is_frozen() -> None:
    caller = CallerIdentity('agent:probe', frozenset({0}), CallerChannel.IDENTIFIED)
    field = 'identity'
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(caller, field, 'agent:other')


def test_caller_channel_never_raises_on_a_malformed_levels_header() -> None:
    """Filings never parse levels, so a header typo never refuses one."""
    assert caller_channel(
        {_LEVELS: '0,,1', _IDENTITY: 'x'}, in_request=True,
    ) is CallerChannel.IDENTIFIED
    assert caller_channel({_LEVELS: '0,,1'}, in_request=True) is CallerChannel.UNIDENTIFIED
    assert caller_channel(
        {_LEVELS: '0,,1', _IDENTITY: 'x'}, in_request=False,
    ) is CallerChannel.IN_PROCESS


# ---------------------------------------------------------------------------
# Escalation.filed_via / resolved_via / resolver_detail
# ---------------------------------------------------------------------------


def _record(**kw: Any) -> Escalation:
    return Escalation(
        id='esc-9760-1',
        task_id='9760',
        agent_role='implementer',
        severity='blocking',
        category='scope_violation',
        summary='caller-identity record test',
        **kw,
    )


def test_record_parses_channels_into_members() -> None:
    esc = _record(filed_via='unidentified', resolved_via='identified')
    assert esc.filed_via is CallerChannel.UNIDENTIFIED
    assert esc.resolved_via is CallerChannel.IDENTIFIED


def test_record_channels_survive_a_json_round_trip() -> None:
    esc = _record(filed_via='unidentified', resolved_via='identified', resolver_detail='d')
    back = Escalation.from_json(esc.to_json())
    assert back.filed_via is CallerChannel.UNIDENTIFIED
    assert back.resolved_via is CallerChannel.IDENTIFIED
    assert back.resolver_detail == 'd'


@pytest.mark.parametrize('field_name', ['filed_via', 'resolved_via'])
def test_unknown_channel_value_names_the_field(field_name: str) -> None:
    with pytest.raises(UnknownEscalationValue) as excinfo:
        _record(**{field_name: 'wifi'})
    assert excinfo.value.field == field_name


def test_channel_fields_default_to_none() -> None:
    esc = _record()
    assert esc.filed_via is None
    assert esc.resolved_via is None
    assert esc.resolver_detail is None


def test_legacy_dict_rehydrates_with_channel_fields_none() -> None:
    data = _record().to_dict()
    for key in ('filed_via', 'resolved_via', 'resolver_detail'):
        data.pop(key)
    esc = Escalation.from_dict(data)
    assert esc.filed_via is None
    assert esc.resolved_via is None
    assert esc.resolver_detail is None
