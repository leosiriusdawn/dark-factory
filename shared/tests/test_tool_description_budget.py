"""Tests for ``shared.tool_description_budget``: the served-size ratchet's helper.

Every measurement goes through a toy ``fastmcp.FastMCP`` driven by an
in-memory ``fastmcp.Client``, so what is checked is what a client is served.
"""
from __future__ import annotations

from types import MappingProxyType

import pytest
from fastmcp import FastMCP

from shared.mcp_server_instructions import CLIENT_INSTRUCTIONS_CAP
from shared.tool_description_budget import (
    Breach,
    BreachKind,
    DescriptionBudget,
    ServedSurface,
    budget_breaches,
    served_surface,
    suggested_budget,
)

_INSTRUCTIONS = 'i' * 300
_ALPHA = 'a' * 120
_BETA = 'b' * 40
_TABLE_HOME = 'toy/tests/test_toy_budget.py::TOY_BUDGET'


def _toy_server() -> FastMCP:
    mcp = FastMCP('description-budget-toy', instructions=_INSTRUCTIONS)

    @mcp.tool(description=_ALPHA)
    def alpha(value: str) -> str:
        return value

    @mcp.tool(description=_BETA)
    def beta(count: int = 0) -> int:
        return count

    return mcp


def _budget(tools: dict[str, int], instructions: int = 1000) -> DescriptionBudget:
    return DescriptionBudget(
        tools=MappingProxyType(tools), instructions=instructions, table_home=_TABLE_HOME
    )


async def test_the_served_surface_is_what_the_server_registered():
    surface = await served_surface(_toy_server())

    assert surface.instructions == _INSTRUCTIONS
    assert dict(surface.descriptions) == {'alpha': _ALPHA, 'beta': _BETA}


async def test_a_surface_within_every_budget_has_no_breaches():
    surface = await served_surface(_toy_server())

    assert budget_breaches(surface, _budget({'alpha': 120, 'beta': 250}, instructions=300)) == []


async def test_an_over_budget_tool_is_one_breach_naming_its_size_and_budget():
    surface = await served_surface(_toy_server())

    [breach] = budget_breaches(surface, _budget({'alpha': 119, 'beta': 250}))

    assert breach == Breach(BreachKind.OVER_BUDGET, 'alpha', 120, 119, _TABLE_HOME)
    message = str(breach)
    assert 'alpha' in message
    assert '120' in message
    assert '119' in message
    assert _TABLE_HOME in message


async def test_a_served_tool_with_no_entry_is_one_breach_with_its_suggested_entry():
    surface = await served_surface(_toy_server())

    [breach] = budget_breaches(surface, _budget({'alpha': 250}))

    assert breach == Breach(BreachKind.UNBUDGETED, 'beta', len(_BETA), None, _TABLE_HOME)
    message = str(breach)
    assert f"'beta': {suggested_budget(len(_BETA))}" in message
    assert _TABLE_HOME in message


async def test_an_entry_for_a_tool_not_served_is_one_stale_breach():
    surface = await served_surface(_toy_server())

    [breach] = budget_breaches(surface, _budget({'alpha': 250, 'beta': 250, 'gamma': 500}))

    assert breach == Breach(BreachKind.STALE_ENTRY, 'gamma', None, 500, _TABLE_HOME)
    message = str(breach)
    assert 'gamma' in message
    assert 'not served' in message
    assert 'alpha' not in message and 'beta' not in message
    assert _TABLE_HOME in message


async def test_instructions_over_their_budget_are_one_breach():
    surface = await served_surface(_toy_server())

    [breach] = budget_breaches(surface, _budget({'alpha': 250, 'beta': 250}, instructions=299))

    assert breach == Breach(BreachKind.INSTRUCTIONS_OVER_BUDGET, None, 300, 299, _TABLE_HOME)
    message = str(breach)
    assert 'instructions' in message
    assert '300' in message
    assert '299' in message
    assert _TABLE_HOME in message


def test_breaches_are_ordered_by_tool_name():
    surface = ServedSurface(
        instructions='', descriptions=MappingProxyType({'zeta': 'z' * 10, 'alpha': 'a' * 10})
    )

    breaches = budget_breaches(surface, _budget({'zeta': 1, 'alpha': 1}))

    assert [breach.name for breach in breaches] == ['alpha', 'zeta']


def test_the_instructions_breach_comes_before_every_tool_breach():
    surface = ServedSurface(
        instructions='i' * 10, descriptions=MappingProxyType({'alpha': 'a' * 10})
    )

    breaches = budget_breaches(surface, _budget({'alpha': 1, 'beta': 1}, instructions=1))

    assert [breach.kind for breach in breaches] == [
        BreachKind.INSTRUCTIONS_OVER_BUDGET,
        BreachKind.OVER_BUDGET,
        BreachKind.STALE_ENTRY,
    ]


@pytest.mark.parametrize(('size', 'expected'), [(0, 250), (1, 250), (249, 250), (250, 500), (1001, 1250)])
def test_the_suggested_budget_is_the_next_multiple_of_250_strictly_above(size, expected):
    assert suggested_budget(size) == expected


@pytest.mark.parametrize('bad', [0, -1])
def test_a_non_positive_tool_budget_is_refused_at_construction(bad):
    with pytest.raises(ValueError, match=rf"alpha.*{bad}"):
        _budget({'alpha': bad})


@pytest.mark.parametrize('bad', [0, -1])
def test_a_non_positive_instructions_budget_is_refused_at_construction(bad):
    with pytest.raises(ValueError, match=rf"instructions.*{bad}"):
        _budget({'alpha': 250}, instructions=bad)


def test_an_instructions_budget_over_the_client_cap_is_refused_at_construction():
    over = CLIENT_INSTRUCTIONS_CAP + 1

    with pytest.raises(ValueError, match=rf"instructions.*{over}"):
        _budget({'alpha': 250}, instructions=over)


def test_an_instructions_budget_at_the_client_cap_is_accepted():
    assert _budget({'alpha': 250}, instructions=CLIENT_INSTRUCTIONS_CAP).instructions == (
        CLIENT_INSTRUCTIONS_CAP
    )
