"""The SINGLE call site of the escalation capability headers in tests.

Every call in ``escalation/tests/`` that sends the ``LEVELS_HEADER`` /
``IDENTITY_HEADER`` capability headers over real HTTP goes through here. Task 3736 deduped
the SERVER-LIFECYCLE half of this harness into ``conftest.py``
(``serve_escalation_mcp`` / ``serve_escalation_mcp_module``); task 4345 folded
the last two copies of the CALL half — near-twin ``_call_over_http`` bodies in
``test_capability_guard_http.py`` and ``test_status_authority_gate.py`` — into
this module (INV-5). That no test module spells the title-case header names as
literals (C6) is not a convention anyone has to remember: it is asserted by an
AST scan in ``test_escalation_http_helper.py``.

WHY A SIBLING MODULE AND NOT A CONFTEST FIXTURE. ``conftest.py`` is for
FIXTURES, and a fixture is unreachable from the module-level ``async def``
per-tool partials that call this. The house convention for a non-fixture test
helper is a uniquely-named, underscore-prefixed sibling module (so pytest never
collects it) — ``_fm_helpers.py``, ``_orch_helpers.py``, ``_dashboard_helpers.py``
— made importable by the ``sys.path.insert(0, str(_TESTS_DIR))`` in the
subproject conftest, which ``tests/scripts/test_pytest_workspace_collection.py``
enforces. A bare ``from conftest import ...`` stays forbidden: the ``conftest``
module name collides across subprojects in ``sys.modules`` under the repo-wide
``--import-mode=importlib``.

WHERE THE HEADER NAMES COME FROM. ``LEVELS_HEADER`` / ``IDENTITY_HEADER`` are
imported from ``escalation/src/escalation/models.py``, which every client (the
harness, the sitting script) and the server read, so a rename cannot split
them. The remaining cross-layer risk, the title-case to lower-case fold across
real HTTP, is pinned end to end by boundary row 16 in
``test_capability_guard_http.py::TestWatcherConnectionHeaders``.

THE ``None`` / ``''`` DISTINCTION. A value of ``None`` omits the header
ENTIRELY; any non-None value — including ``''`` — is sent verbatim. The gate is
``is not None``, never truthiness. Since S2 ε an empty identity header counts as
none (``escalation.models.parse_caller_identity``), while an empty levels header
is malformed (``bad_capability_header``), so the omission stays observable end
to end on the levels header. Both halves of the helper's contract are pinned in
``test_escalation_http_helper.py``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypedDict

from fastmcp import Client
from fastmcp.client.client import CallToolResult
from fastmcp.client.transports import StreamableHttpTransport

from escalation.authority import watcher_connection_headers
from escalation.models import IDENTITY_HEADER, LEVELS_HEADER


class CapabilityKwargs(TypedDict, total=False):
    """The seat keywords, as a mapping a caller ``**``-unpacks into a call.

    ``levels=`` / ``identity=`` are built into headers by
    :func:`capability_headers`; ``headers=`` is sent verbatim. Set either the
    first two or the third, never both (:func:`escalation_http_call` raises).

    Annotate such a mapping with this rather than leaving it a ``dict[str, str]``:
    the type checker matches a plain dict's values against EVERY keyword of
    :func:`escalation_http_call`, ``headers: Mapping[str, str]`` included, and
    rejects a ``str``, while a TypedDict names only the keys it carries.
    """

    levels: str | None
    identity: str | None
    headers: Mapping[str, str] | None


# The supervised watcher's seat: the exact headers the harness puts in its
# mcp_config, derived from the watcher's ceiling in escalation.authority, so a
# suite impersonating the watcher follows any change to that ceiling.
WATCHER_CAPABILITY: CapabilityKwargs = {'headers': watcher_connection_headers()}


def capability_headers(
    *,
    levels: str | None = None,
    identity: str | None = None,
) -> dict[str, str]:
    """Build the capability request headers for an escalation HTTP call.

    *levels* / *identity*, when not None, become the ``LEVELS_HEADER`` /
    ``IDENTITY_HEADER`` request headers; when
    None the header is omitted entirely (never sent as an empty string), so a
    header-less call exercises the exact same default-open path a real
    header-less client would hit.

    This is the one place these tests build the headers from parts.
    """
    headers: dict[str, str] = {}
    if levels is not None:
        headers[LEVELS_HEADER] = levels
    if identity is not None:
        headers[IDENTITY_HEADER] = identity
    return headers


async def escalation_http_call(
    base_url: str,
    tool_name: str,
    *,
    levels: str | None = None,
    identity: str | None = None,
    headers: Mapping[str, str] | None = None,
    **tool_kwargs: Any,
) -> dict[str, Any]:
    """Call *tool_name* on a running escalation server over real HTTP.

    Drives a RUNNING FastMCP escalation server rather than calling
    ``tool.fn(...)`` in-process, because
    ``fastmcp.server.dependencies.get_http_headers()`` only resolves real
    request headers under an ASGI request context — an in-process call always
    sees ``{}``, which would make the capability gate untestable.

    *levels* / *identity* are forwarded to :func:`capability_headers`.
    *headers*, instead, is sent verbatim (e.g. the watcher's
    ``escalation.authority.watcher_connection_headers()``, exactly as the
    harness puts it in its mcp_config); combining it with *levels* or
    *identity* raises ``ValueError``. Every other keyword is passed through to
    the tool. Returns ``result.data``.

    The per-tool partials in the consumer modules (``_resolve_over_http`` /
    ``_promote_over_http`` / ``_stamp_triage_over_http``) are one-liners over
    this, so the header construction cannot drift between them.
    """
    result = await _call_tool(
        base_url, tool_name, tool_kwargs,
        levels=levels, identity=identity, headers=headers,
    )
    return result.data


async def escalation_http_rows(
    base_url: str,
    tool_name: str,
    *,
    levels: str | None = None,
    identity: str | None = None,
    headers: Mapping[str, str] | None = None,
    **tool_kwargs: Any,
) -> list[dict[str, Any]]:
    """The rows of a LIST-returning tool on a running escalation server.

    Same transport and headers as :func:`escalation_http_call`, but returns
    ``result.structured_content['result']``: ``result.data`` is no use for a
    list-returning tool, because fastmcp turns each ``dict[str, Any]`` row into
    an opaque object with no fields.
    """
    result = await _call_tool(
        base_url, tool_name, tool_kwargs,
        levels=levels, identity=identity, headers=headers,
    )
    assert result.structured_content is not None
    return result.structured_content['result']


async def _call_tool(
    base_url: str,
    tool_name: str,
    tool_kwargs: dict[str, Any],
    *,
    levels: str | None = None,
    identity: str | None = None,
    headers: Mapping[str, str] | None = None,
) -> CallToolResult:
    if headers is None:
        sent = capability_headers(levels=levels, identity=identity)
    elif levels is not None or identity is not None:
        raise ValueError('headers= is sent verbatim; do not combine it with levels= or identity=')
    else:
        sent = dict(headers)
    transport = StreamableHttpTransport(f'{base_url}/mcp/', headers=sent)
    async with Client(transport) as client:
        return await client.call_tool(tool_name, tool_kwargs)
