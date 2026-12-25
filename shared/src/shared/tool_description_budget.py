"""How many characters of tool descriptions an MCP server serves, held to a budget.

An agent pays for every served tool description and the server's
``instructions`` in context, so each server keeps a checked-in
:class:`DescriptionBudget` table in its own tests and holds its served surface
to it with :func:`budget_breaches`. Raising an entry is then a reviewed diff
rather than silent growth.

:func:`served_surface` measures through an in-memory ``fastmcp.Client``, so
the sizes are what a client is served: it works the same for the bundled
``mcp`` FastMCP and for fastmcp 3.x servers, list-time middleware included.
Not re-exported from ``shared/__init__``, so ``import shared`` does not pull
in fastmcp.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING

from fastmcp import Client

from shared.mcp_server_instructions import CLIENT_INSTRUCTIONS_CAP

if TYPE_CHECKING:
    from fastmcp import FastMCP
    from mcp.server.fastmcp import FastMCP as FastMCP1Server

BUDGET_STEP = 250


@dataclass(frozen=True)
class ServedSurface:
    """What a client is served: the instructions, and each tool's description."""

    instructions: str
    descriptions: Mapping[str, str]


async def served_surface(server: FastMCP | FastMCP1Server) -> ServedSurface:
    """Measure *server* through an in-memory client handshake and tool listing."""
    async with Client(server) as client:
        initialize_result = client.initialize_result
        if initialize_result is None:
            raise RuntimeError('the MCP handshake did not complete')
        tools = await client.list_tools()
    return ServedSurface(
        instructions=initialize_result.instructions or '',
        descriptions=MappingProxyType({tool.name: tool.description or '' for tool in tools}),
    )


@dataclass(frozen=True)
class DescriptionBudget:
    """A server's served-size limits: one per tool, and one for its instructions.

    ``table_home`` is the ``path::NAME`` of the table, which every breach
    names so a failure says which file to edit.
    """

    tools: Mapping[str, int]
    instructions: int
    table_home: str

    def __post_init__(self) -> None:
        for name, limit in self.tools.items():
            if limit <= 0:
                raise ValueError(
                    f'tool budget {name!r} is {limit}; every budget must be positive'
                )
        if self.instructions <= 0:
            raise ValueError(
                f'the instructions budget is {self.instructions}; it must be positive'
            )
        if self.instructions > CLIENT_INSTRUCTIONS_CAP:
            raise ValueError(
                f'the instructions budget is {self.instructions}, over the client cap of '
                f'{CLIENT_INSTRUCTIONS_CAP}: text past the cap is cut before the agent '
                'reads it (shared.mcp_server_instructions.CLIENT_INSTRUCTIONS_CAP)'
            )


def suggested_budget(size: int, step: int = BUDGET_STEP) -> int:
    """The next multiple of *step* strictly above *size*: at least one char of headroom."""
    return (size // step + 1) * step


class BreachKind(StrEnum):
    """How a served surface breaks its budget."""

    INSTRUCTIONS_OVER_BUDGET = 'instructions_over_budget'
    OVER_BUDGET = 'over_budget'
    UNBUDGETED = 'unbudgeted'
    STALE_ENTRY = 'stale_entry'


@dataclass(frozen=True)
class Breach:
    """One breach of a :class:`DescriptionBudget`; ``str()`` renders the failure message.

    ``name`` is the tool's name, None for the instructions. ``size`` is the
    served char count, None for a stale entry, whose tool is not served.
    ``limit`` is the budget, None for an unbudgeted tool. ``table_home`` is the
    budget's ``table_home``, so the message says which file to edit.
    """

    kind: BreachKind
    name: str | None
    size: int | None
    limit: int | None
    table_home: str

    def __str__(self) -> str:
        home = self.table_home
        match self.kind:
            case BreachKind.INSTRUCTIONS_OVER_BUDGET:
                return (
                    f'instructions: served {self.size} chars, over the budget of '
                    f'{self.limit} in {home}'
                )
            case BreachKind.STALE_ENTRY:
                return (
                    f'{self.name}: has a budget of {self.limit} in {home} but is not served; '
                    'delete the stale entry'
                )
            case BreachKind.UNBUDGETED:
                assert self.size is not None
                return (
                    f'{self.name}: served {self.size} chars with no entry in {home}; add '
                    f'{self.name!r}: {suggested_budget(self.size)}'
                )
            case BreachKind.OVER_BUDGET:
                return (
                    f'{self.name}: served {self.size} chars, over its budget of '
                    f'{self.limit} in {home}'
                )


def budget_breaches(surface: ServedSurface, budget: DescriptionBudget) -> list[Breach]:
    """Every breach of *budget* by *surface*; empty when it fits.

    The instructions breach comes first, then the tool breaches sorted by tool
    name, so a failure diffs stably.
    """
    home = budget.table_home
    breaches: list[Breach] = []
    served_instructions = len(surface.instructions)
    if served_instructions > budget.instructions:
        breaches.append(Breach(
            BreachKind.INSTRUCTIONS_OVER_BUDGET, None, served_instructions,
            budget.instructions, home,
        ))
    for name in sorted(set(surface.descriptions) | set(budget.tools)):
        limit = budget.tools.get(name)
        if name not in surface.descriptions:
            breaches.append(Breach(BreachKind.STALE_ENTRY, name, None, limit, home))
            continue
        size = len(surface.descriptions[name])
        if limit is None:
            breaches.append(Breach(BreachKind.UNBUDGETED, name, size, None, home))
        elif size > limit:
            breaches.append(Breach(BreachKind.OVER_BUDGET, name, size, limit, home))
    return breaches
