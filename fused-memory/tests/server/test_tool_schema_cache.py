"""SchemaCachingFastMCP: a tool's schema is derived once, yet every server keeps its own tool.

fused_memory.server.tool_schema_cache.SchemaCachingFastMCP reuses the schema
fastmcp derived for a tool definition on every later registration of that
definition, and builds a fresh Tool for each registration. These tests drive it
only through public FastMCP API (the ``@server.tool()`` decorator,
``list_tools`` and ``call_tool``, with derivations counted on fastmcp's public
``Tool.from_function``) and hold it to three promises: every server dispatches
to its OWN function, lists exactly the schema a plain
``mcp.server.fastmcp.FastMCP`` would list for it, and a ``create_mcp_server``
build over definitions already seen derives no schema at all.
"""

from __future__ import annotations

import logging
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.fastmcp.tools import Tool
from pydantic import BaseModel

from fused_memory.server.tool_errors import mcp_tool_errors
from fused_memory.server.tool_schema_cache import SchemaCachingFastMCP
from fused_memory.server.tools import create_mcp_server


def _structured(result: Any) -> Any:
    """The structured half of what ``FastMCP.call_tool`` returns for a typed tool."""
    _content, structured = result
    return structured


async def _listed(server: FastMCP, name: str) -> Any:
    """The one tool *server* lists under *name*."""
    matches = [tool for tool in await server.list_tools() if tool.name == name]
    assert len(matches) == 1, f'{name!r} listed {len(matches)} times'
    return matches[0]


# --- (a) per-server dispatch -------------------------------------------------


def _make_payload_tool(payload: str):
    async def payload_tool() -> dict[str, str]:
        """Return the payload this closure was built over."""
        return {'payload': payload}

    return payload_tool


class TestEachServerDispatchesToItsOwnFunction:
    @pytest.mark.asyncio
    async def test_closures_of_one_def_answer_from_their_own_server(self):
        first = SchemaCachingFastMCP('first')
        second = SchemaCachingFastMCP('second')
        first.tool()(_make_payload_tool('first-payload'))
        second.tool()(_make_payload_tool('second-payload'))

        assert _structured(await first.call_tool('payload_tool', {})) == {
            'payload': 'first-payload'
        }
        assert _structured(await second.call_tool('payload_tool', {})) == {
            'payload': 'second-payload'
        }


# --- (b) schema parity with fastmcp ------------------------------------------


class _Reply(BaseModel):
    count: int
    label: str


async def plain_tool(query: str, limit: int = 10, tags: list[str] | None = None) -> dict[str, Any]:
    """A plain async tool with typed and defaulted parameters."""
    return {'query': query, 'limit': limit, 'tags': tags}


@mcp_tool_errors()
async def wrapped_tool(project_id: str, include_planned: bool = False) -> dict[str, Any]:
    """A tool wrapped the way tools.py wraps every tool."""
    return {'project_id': project_id, 'include_planned': include_planned}


async def context_tool(name: str, ctx: Context | None = None) -> dict[str, Any]:
    """A tool that takes the request context, which no schema may show."""
    return {'name': name}


async def structured_tool(seed: int) -> _Reply:
    """A tool whose return annotation is a structured model."""
    return _Reply(count=seed, label=str(seed))


_PARITY_SHAPES = pytest.mark.parametrize(
    'fn',
    [plain_tool, wrapped_tool, context_tool, structured_tool],
    ids=['plain', 'wrapped', 'context', 'structured-return'],
)


class TestSchemaParityWithFastMCP:
    @_PARITY_SHAPES
    @pytest.mark.asyncio
    async def test_every_registration_lists_what_fastmcp_lists(self, fn):
        plain = FastMCP('plain')
        plain.tool()(fn)
        expected = await _listed(plain, fn.__name__)

        # Two caching servers: the second registration is the one a template serves.
        for server_name in ('caching-first', 'caching-second'):
            caching = SchemaCachingFastMCP(server_name)
            caching.tool()(fn)
            listed = await _listed(caching, fn.__name__)

            assert listed.inputSchema == expected.inputSchema
            assert listed.outputSchema == expected.outputSchema
            assert listed.description == expected.description

    @pytest.mark.asyncio
    async def test_the_context_parameter_stays_out_of_the_schema(self):
        caching = SchemaCachingFastMCP('caching')
        caching.tool()(context_tool)

        listed = await _listed(caching, 'context_tool')

        assert set(listed.inputSchema['properties']) == {'name'}


# --- (c) shared wrapper code -------------------------------------------------


@mcp_tool_errors()
async def alpha_tool(count: int) -> dict[str, Any]:
    """Alpha: takes one integer."""
    return {'count': count}


@mcp_tool_errors()
async def beta_tool(label: str, strict: bool = False) -> dict[str, Any]:
    """Beta: takes a string and a flag."""
    return {'label': label, 'strict': strict}


class TestSharedWrapperCodeDoesNotMergeTools:
    @pytest.mark.asyncio
    async def test_two_wrapped_tools_on_one_server_list_their_own_schemas(self):
        plain = FastMCP('plain')
        plain.tool()(alpha_tool)
        plain.tool()(beta_tool)

        for server_name in ('caching-first', 'caching-second'):
            caching = SchemaCachingFastMCP(server_name)
            caching.tool()(alpha_tool)
            caching.tool()(beta_tool)

            alpha = await _listed(caching, 'alpha_tool')
            beta = await _listed(caching, 'beta_tool')

            assert set(alpha.inputSchema['properties']) == {'count'}
            assert set(beta.inputSchema['properties']) == {'label', 'strict'}
            assert alpha.inputSchema == (await _listed(plain, 'alpha_tool')).inputSchema
            assert beta.inputSchema == (await _listed(plain, 'beta_tool')).inputSchema
            assert alpha.description != beta.description


# --- (d) per-closure defaults and descriptions -------------------------------


def _make_defaulted_tool(default: int):
    async def defaulted_tool(limit: int = default) -> dict[str, int]:
        """Return the limit it was called with."""
        return {'limit': limit}

    return defaulted_tool


def _make_described_tool(doc: str | None = None):
    async def described_tool(topic: str) -> dict[str, str]:
        """The docstring the def carries."""
        return {'topic': topic}

    if doc is not None:
        described_tool.__doc__ = doc
    return described_tool


class TestPerClosureDefaultsAndDescriptions:
    @pytest.mark.asyncio
    async def test_each_closure_lists_and_applies_its_own_default(self):
        five = SchemaCachingFastMCP('five')
        seven = SchemaCachingFastMCP('seven')
        five.tool()(_make_defaulted_tool(5))
        seven.tool()(_make_defaulted_tool(7))

        five_listed = await _listed(five, 'defaulted_tool')
        seven_listed = await _listed(seven, 'defaulted_tool')

        assert five_listed.inputSchema['properties']['limit']['default'] == 5
        assert seven_listed.inputSchema['properties']['limit']['default'] == 7
        assert _structured(await five.call_tool('defaulted_tool', {})) == {'limit': 5}
        assert _structured(await seven.call_tool('defaulted_tool', {})) == {'limit': 7}

    @pytest.mark.asyncio
    async def test_a_later_closure_lists_its_own_docstring(self):
        first = SchemaCachingFastMCP('first')
        first.tool()(_make_described_tool())
        later = SchemaCachingFastMCP('later')
        later.tool()(_make_described_tool('A docstring set on this closure only.'))

        assert (await _listed(first, 'described_tool')).description == (
            'The docstring the def carries.'
        )
        assert (await _listed(later, 'described_tool')).description == (
            'A docstring set on this closure only.'
        )

    @pytest.mark.asyncio
    async def test_a_later_registration_lists_its_own_decorator_description(self):
        first = SchemaCachingFastMCP('first')
        first.tool()(_make_described_tool())
        later = SchemaCachingFastMCP('later')
        later.tool(description='The decorator says this instead.')(_make_described_tool())

        assert (await _listed(first, 'described_tool')).description == (
            'The docstring the def carries.'
        )
        assert (await _listed(later, 'described_tool')).description == (
            'The decorator says this instead.'
        )


# --- (e) no shared mutable schema --------------------------------------------


def _make_mutable_schema_tool():
    async def mutable_schema_tool(query: str, limit: int = 3) -> _Reply:
        """A tool whose listed schemas a consumer mutates."""
        return _Reply(count=limit, label=query)

    return mutable_schema_tool


class TestNoSharedMutableSchema:
    @pytest.mark.asyncio
    async def test_mutating_one_servers_listed_schema_leaves_another_servers_alone(self):
        plain = FastMCP('plain')
        plain.tool()(_make_mutable_schema_tool())
        expected = (await _listed(plain, 'mutable_schema_tool')).inputSchema
        expected_output = (await _listed(plain, 'mutable_schema_tool')).outputSchema

        mutated = SchemaCachingFastMCP('mutated')
        mutated.tool()(_make_mutable_schema_tool())
        bystander = SchemaCachingFastMCP('bystander')
        bystander.tool()(_make_mutable_schema_tool())

        schema = (await _listed(mutated, 'mutable_schema_tool')).inputSchema
        schema['properties']['query']['title'] = 'MUTATED'
        schema['properties'].pop('limit')
        schema['required'].append('MUTATED')
        output = (await _listed(mutated, 'mutable_schema_tool')).outputSchema
        output['properties']['count']['title'] = 'MUTATED'
        output['required'].append('MUTATED')

        latecomer = SchemaCachingFastMCP('latecomer')
        latecomer.tool()(_make_mutable_schema_tool())

        for server in (bystander, latecomer):
            listed = await _listed(server, 'mutable_schema_tool')
            assert listed.inputSchema == expected
            assert listed.outputSchema == expected_output


# --- (f) duplicates ----------------------------------------------------------


async def kept_tool() -> dict[str, str]:
    """The first tool registered under the shared name."""
    return {'which': 'kept'}


async def dropped_tool() -> dict[str, str]:
    """The second tool registered under the shared name."""
    return {'which': 'dropped'}


class TestDuplicateNamesKeepTheFirst:
    @pytest.mark.asyncio
    async def test_a_second_tool_under_an_existing_name_keeps_the_first(self, caplog):
        caching = SchemaCachingFastMCP('caching')
        caching.tool(name='shared_name')(kept_tool)

        with caplog.at_level(logging.WARNING):
            caching.tool(name='shared_name')(dropped_tool)

        assert [tool.name for tool in await caching.list_tools()] == ['shared_name']
        assert (await _listed(caching, 'shared_name')).description == (
            'The first tool registered under the shared name.'
        )
        assert _structured(await caching.call_tool('shared_name', {})) == {'which': 'kept'}
        assert 'Tool already exists: shared_name' in caplog.text

    @pytest.mark.asyncio
    async def test_warn_on_duplicate_tools_false_survives_the_manager_swap(self, caplog):
        caching = SchemaCachingFastMCP('caching', warn_on_duplicate_tools=False)
        caching.tool(name='quiet_name')(kept_tool)

        with caplog.at_level(logging.WARNING):
            caching.tool(name='quiet_name')(dropped_tool)

        assert _structured(await caching.call_tool('quiet_name', {})) == {'which': 'kept'}
        assert 'Tool already exists' not in caplog.text

    @pytest.mark.asyncio
    async def test_tools_passed_to_the_constructor_survive_the_manager_swap(self):
        caching = SchemaCachingFastMCP('caching', tools=[Tool.from_function(kept_tool)])

        assert _structured(await caching.call_tool('kept_tool', {})) == {'which': 'kept'}


# --- create_mcp_server builds on the cache -----------------------------------


def _replay_service(items_queued: int) -> AsyncMock:
    service = AsyncMock()
    service.replay_from_store.return_value = items_queued
    return service


class TestCreateMcpServerBuildsOnTheCache:
    @pytest.mark.asyncio
    async def test_two_servers_list_the_same_tools_and_schemas(self):
        first = {tool.name: tool for tool in await create_mcp_server(AsyncMock()).list_tools()}
        second = {tool.name: tool for tool in await create_mcp_server(AsyncMock()).list_tools()}

        assert first.keys() == second.keys()
        for name, tool in first.items():
            assert tool.inputSchema == second[name].inputSchema, name
            assert tool.outputSchema == second[name].outputSchema, name

    @pytest.mark.asyncio
    async def test_a_tool_reaches_its_own_servers_memory_service(self):
        first_service = _replay_service(items_queued=1)
        second_service = _replay_service(items_queued=2)
        first = create_mcp_server(first_service)
        second = create_mcp_server(second_service)

        # replay_to_graphiti takes no request context, so FastMCP's public
        # call_tool drives it outside a request.
        first_reply = _structured(
            await first.call_tool('replay_to_graphiti', {'project_id': 'first_project'})
        )
        second_reply = _structured(
            await second.call_tool('replay_to_graphiti', {'project_id': 'second_project'})
        )

        first_service.replay_from_store.assert_awaited_once_with(
            source_project_id='first_project', limit=None
        )
        second_service.replay_from_store.assert_awaited_once_with(
            source_project_id='second_project', limit=None
        )
        assert first_reply['items_queued'] == 1
        assert second_reply['items_queued'] == 2

    def test_a_build_over_definitions_already_seen_derives_no_schema(self, monkeypatch):
        derived: list[str] = []
        from_function = Tool.from_function

        def counting_from_function(cls, fn, *args, **kwargs):
            derived.append(fn.__name__)
            return from_function(fn, *args, **kwargs)

        monkeypatch.setattr(Tool, 'from_function', classmethod(counting_from_function))

        # Cold or already warm from another test: either way, after this build
        # every tools.py definition has been seen once in this process.
        create_mcp_server(AsyncMock())
        derived.clear()
        create_mcp_server(AsyncMock())

        assert derived == []

        # The counter does see the cache's derivations: a definition never met
        # before (a docstring no registration has carried) derives exactly once.
        SchemaCachingFastMCP('fresh').tool()(
            _make_described_tool(f'Never registered before: {uuid4()}')
        )
        assert derived == ['described_tool']

    def test_create_mcp_server_returns_a_schema_caching_server(self):
        assert isinstance(create_mcp_server(AsyncMock()), SchemaCachingFastMCP)
