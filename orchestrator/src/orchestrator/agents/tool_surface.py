"""Which fused-memory/escalation tools and situational built-ins a dispatched Claude session may see, and the deny that hides the rest.

deny = (catalogue − visible) ∪ (situational − kept), from
``plans/tool-surface-slimming-prd.md`` §4.2. Under bypassPermissions an
allow list only pre-approves a tool; only ``--disallowed-tools`` hides one, so
every surface that does not deny ``'*'`` carries the derived list. AgentRole
(``orchestrator/src/orchestrator/agents/roles.py``) derives it through
role_denies. A dispatched surface that is not an AgentRole, such as the watcher
(``orchestrator/src/orchestrator/harness.py``) or the investigator
(``orchestrator/src/orchestrator/dry_run_unblock.py``), derives it through
declare_surface, which also records the surface in named_surfaces so the
catalogue placement checks in ``orchestrator/tests/test_role_tool_surfaces.py``
cover it.
"""
from __future__ import annotations

import re
from collections.abc import Collection, Mapping, Sequence
from types import MappingProxyType

from shared.mcp_tool_catalogue import MCP_TOOL_CATALOGUE, McpServer, id_visible_in

__all__ = [
    'SITUATIONAL_BUILTIN_TOOLS',
    'RoleDenies',
    'catalogue_tools_named_in',
    'declare_surface',
    'named_surfaces',
    'role_denies',
    'surface_denies',
    'with_surface_denies',
]

# Built-ins some dispatched surfaces call and others never do; a surface keeps
# one iff its visible set (for a role, allowed_tools) lists it.
SITUATIONAL_BUILTIN_TOOLS: tuple[str, ...] = ('Glob',)

_CATALOGUE_ID_RE = re.compile(
    r'mcp__(?:' + '|'.join(re.escape(s.value) for s in McpServer) + r')__[A-Za-z0-9_]+'
)


class RoleDenies(list[str]):
    """A role's full deny list that remembers which entries the role declared.

    It is the list dispatch passes to ``--disallowed-tools``. ``declared`` is
    the part the role's constructor passed. AgentRole.__post_init__ derives
    from ``declared`` again whenever it is handed a RoleDenies, so a
    ``dataclasses.replace`` that widens a role's visible set drops the newly
    visible tool from the deny and does not blame the caller for a deny it
    never declared.
    """

    def __init__(self, tools: Sequence[str], *, declared: Sequence[str]) -> None:
        super().__init__(tools)
        self.declared: tuple[str, ...] = tuple(declared)


def surface_denies(visible: Collection[str]) -> tuple[str, ...]:
    """Every catalogue id *visible* does not show, in catalogue order, then each unkept situational built-in."""
    return (
        *(t for t in MCP_TOOL_CATALOGUE.tool_ids if not id_visible_in(t, visible)),
        *(t for t in SITUATIONAL_BUILTIN_TOOLS if t not in visible),
    )


def with_surface_denies(declared: Sequence[str], visible: Collection[str]) -> list[str]:
    """*declared* in order, then each surface deny it lacks; idempotent."""
    tools = list(declared)
    return [*tools, *(t for t in surface_denies(visible) if t not in tools)]


_NAMED_SURFACES: dict[str, frozenset[str]] = {}


def declare_surface(name: str, *, declared: Sequence[str], visible: Collection[str]) -> list[str]:
    """Record the non-AgentRole surface *name* and return its full deny list.

    The deny is with_surface_denies(*declared*, *visible*). Declaring *name*
    again with the same visible set is a no-op, which a module reload needs;
    a different visible set raises ValueError.
    """
    shown = frozenset(visible)
    previous = _NAMED_SURFACES.setdefault(name, shown)
    if previous != shown:
        raise ValueError(
            f'tool surface {name!r} is already declared with a different visible set: '
            f'only in the earlier one {sorted(previous - shown)}, '
            f'only in this one {sorted(shown - previous)}. Give each surface its own name.'
        )
    return with_surface_denies(declared, shown)


def named_surfaces() -> Mapping[str, frozenset[str]]:
    """Every surface declare_surface has recorded so far, by name, to its visible set."""
    return MappingProxyType(dict(_NAMED_SURFACES))


def catalogue_tools_named_in(text: str) -> frozenset[str]:
    """The catalogue tool ids *text* spells out in full (``mcp__<server>__<name>``)."""
    return frozenset(_CATALOGUE_ID_RE.findall(text)) & frozenset(MCP_TOOL_CATALOGUE.tool_ids)


def role_denies(
    role_name: str,
    *,
    system_prompt: str,
    allowed_tools: Collection[str],
    ungranted_visible_tools: Collection[str],
    declared_denies: Sequence[str],
) -> RoleDenies:
    """The role's full deny list: its declared denies, then its surface denies.

    A RoleDenies passed as *declared_denies* contributes only its ``declared``
    part, so deriving again from a role's own result re-derives instead of
    treating the earlier surface deny as declared.

    Raises ValueError when an ungranted visible tool is not a catalogue id, when
    a visible catalogue id or a kept situational built-in is also declared
    denied, or when the system prompt names a catalogue tool the result hides
    (PRD §5 contract 3: a role is never told to call a tool it cannot see).
    """
    known = frozenset(MCP_TOOL_CATALOGUE.tool_ids)
    unknown = sorted(t for t in ungranted_visible_tools if t not in known)
    if unknown:
        raise ValueError(
            f'role {role_name!r}: every ungranted_visible_tools entry must be a tool id in '
            f'shared/src/shared/mcp_tool_catalogue.py; not catalogued: {unknown}. '
            f'Fix the spelling, or catalogue the tool first.'
        )
    if isinstance(declared_denies, RoleDenies):
        declared_denies = declared_denies.declared
    visible = frozenset(allowed_tools) | frozenset(ungranted_visible_tools)
    shown = {t for t in known if id_visible_in(t, visible)}
    shown.update(t for t in SITUATIONAL_BUILTIN_TOOLS if t in visible)
    contradicted = sorted(t for t in declared_denies if t in shown)
    if contradicted:
        raise ValueError(
            f'role {role_name!r}: a tool cannot be both visible and denied; '
            f'{contradicted} are in allowed_tools or ungranted_visible_tools and also in '
            f'disallowed_tools. Remove each from one side.'
        )
    denies = with_surface_denies(declared_denies, visible)
    hidden_but_named = sorted(catalogue_tools_named_in(system_prompt) & frozenset(denies))
    if hidden_but_named:
        raise ValueError(
            f'role {role_name!r}: its system prompt names {hidden_but_named}, which its '
            f'tool surface hides (PRD tool-surface-slimming §5 contract 3). Add each to the '
            f"role's allowed_tools or ungranted_visible_tools "
            f'(orchestrator/src/orchestrator/agents/role_tool_surfaces.py), '
            f'or reword the prompt.'
        )
    return RoleDenies(denies, declared=declared_denies)
