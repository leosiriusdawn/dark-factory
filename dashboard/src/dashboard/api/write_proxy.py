"""The dashboard's operator write routes, each one fused-memory MCP tool call.

Every route here validates its request body and then proxies exactly one
tool call (one per named field for clear-override) through
``_mcp_write_proxy``. A failure that proves the request never reached the
server fails over to the next fused-memory URL; any other failure answers
502 ``fused_memory_outcome_unknown`` with no retry, because every URL reaches
the same store and none of these tools is idempotent (DESIGN.md "Curator
Tickets & Routing Invariant").
"""

from __future__ import annotations

import json
import logging

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from shared.task_priorities import PRIORITY_TIERS, pinned_storage_refusal

from dashboard.config import DashboardConfig
from dashboard.data import mcp_client
from dashboard.data.mcp_fanout import (
    FANOUT_FAILURE_EXCEPTIONS,
    PreformattedFanoutError,
    describe_exc,
    first_success,
)

router = APIRouter()
logger = logging.getLogger(__name__)


# Bounds each URL's rendered 'Type: message' cause in the 502 detail; the
# call-site WARNING keeps the full text.
_MCP_WRITE_DETAIL_CHAR_LIMIT = 200


def _fused_memory_unreachable_response(errors: list[str]) -> JSONResponse:
    return JSONResponse(
        {'error': 'fused_memory_unreachable', 'detail': '; '.join(errors)},
        status_code=502,
    )


def _fused_memory_outcome_unknown_response(errors: list[str]) -> JSONResponse:
    return JSONResponse(
        {'error': 'fused_memory_outcome_unknown', 'detail': '; '.join(errors)},
        status_code=502,
    )


async def _mcp_write_proxy(
    http_client: httpx.AsyncClient,
    config: DashboardConfig,
    tool_name: str,
    args: dict,
    *,
    treat_not_found_as_404: bool = True,
) -> JSONResponse:
    """The single MCP-write proxy behind the curator-cancel and scheduler write routes.

    Validation and argument construction stay in the calling route handler.
    This calls *tool_name* on fused_memory_urls in order, rendering transport
    errors and mapping not_found to 404 when *treat_not_found_as_404*. It fails
    over to the next URL only when the failure proves the request never reached
    the server, answering 502 ``fused_memory_unreachable`` when every URL fails
    that way. Any other failure answers 502 ``fused_memory_outcome_unknown``
    without trying another URL, because every URL reaches the same store and
    none of these tools is idempotent (DESIGN.md "Curator Tickets & Routing
    Invariant").
    """

    async def _call(url: str) -> JSONResponse:
        try:
            result = await mcp_client.mcp_tool_call(http_client, url, tool_name, args)
        except FANOUT_FAILURE_EXCEPTIONS as exc:
            # Rendering rationale: the describe_exc and PreformattedFanoutError docstrings.
            detail = describe_exc(exc)
            logger.warning('%s failed for %s: %s', tool_name, url, detail)
            raise PreformattedFanoutError(detail[:_MCP_WRITE_DETAIL_CHAR_LIMIT]) from exc
        # A non-dict result (list, None) is forwarded verbatim, never a 500.
        if (
            treat_not_found_as_404
            and isinstance(result, dict)
            and result.get('error') == 'not_found'
        ):
            return JSONResponse(result, status_code=404)
        return JSONResponse(result)

    return await first_success(
        config.fused_memory_urls,
        _call,
        log_label=tool_name,
        # _call already logs each failing URL at WARNING, so first_success
        # stays quiet and the failure is reported exactly once.
        log_failures=False,
        offline_result=_fused_memory_unreachable_response,
        ambiguous_result=_fused_memory_outcome_unknown_response,
    )


@router.post('/api/v2/dashboard/curator/cancel')
async def api_curator_cancel(request: Request) -> JSONResponse:
    """Proxy POST /curator/cancel → fused-memory cancel_ticket MCP tool.

    Accepts ``{"ticket_id": "tkt_..."}`` and returns the tool's response
    verbatim.  Status-code mapping:
      - ``error == 'not_found'``    → 404
      - network / transport errors  → 502
      - everything else             → 200
    """
    try:
        body = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        body = None

    ticket_id = body.get('ticket_id') if isinstance(body, dict) else None
    if not isinstance(ticket_id, str) or not ticket_id.startswith('tkt_'):
        return JSONResponse(
            {
                'error': 'invalid_ticket_id',
                'detail': "ticket_id must be a string starting with 'tkt_'",
            },
            status_code=400,
        )

    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client

    # Each ticket lives on exactly one fused-memory instance, so not_found from
    # the first reachable URL is authoritative and short-circuits the fan-out
    # as a 404. Rationale: DESIGN.md → "Curator Tickets & Routing Invariant".
    return await _mcp_write_proxy(
        http_client,
        config,
        'cancel_ticket',
        {'ticket_id': ticket_id},
        treat_not_found_as_404=True,
    )


# Dashboard boundary uses 'ttl_until' (matching the row/override shape).
# The MCP tool expects 'ttl' — translation happens in api_scheduler_clear_override.
_VALID_CLEAR_FIELDS = frozenset({'boost_tier', 'pinned', 'reserve_now', 'ttl_until'})


@router.post('/api/v2/dashboard/scheduler/override')
async def api_scheduler_override(request: Request) -> JSONResponse:
    """Proxy POST /scheduler/override → set_task_priority_override MCP tool."""
    try:
        body = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        body = None

    if not isinstance(body, dict):
        return JSONResponse({'error': 'invalid_body'}, status_code=400)

    task_id = body.get('task_id')
    if not isinstance(task_id, str) or not task_id:
        return JSONResponse({'error': 'invalid_task_id'}, status_code=400)

    project_root = body.get('project_root')
    if not isinstance(project_root, str) or not project_root:
        return JSONResponse({'error': 'invalid_project_root'}, status_code=400)

    boost_tier = body.get('boost_tier')
    pinned_refusal = pinned_storage_refusal('boost_tier', boost_tier)
    if pinned_refusal is not None:
        return JSONResponse(
            {'error': 'invalid_boost_tier', 'detail': pinned_refusal},
            status_code=400,
        )
    if boost_tier is not None and boost_tier not in PRIORITY_TIERS:
        return JSONResponse(
            {
                'error': 'invalid_boost_tier',
                'detail': f'must be one of {sorted(PRIORITY_TIERS)}',
            },
            status_code=400,
        )

    # Type-check bool fields before forwarding — forwarding 'yes'/1 verbatim
    # would surface whatever fused-memory chooses to return, inconsistent with
    # the strict validation applied to boost_tier/ttl_minutes/task_id/project_root.
    pinned = body.get('pinned')
    if pinned is not None and not isinstance(pinned, bool):
        return JSONResponse({'error': 'invalid_pinned'}, status_code=400)

    reserve_now = body.get('reserve_now')
    if reserve_now is not None and not isinstance(reserve_now, bool):
        return JSONResponse({'error': 'invalid_reserve_now'}, status_code=400)

    pin_order = body.get('pin_order')
    # Reject non-integer pin_order (bool subclasses int in Python, so exclude it)
    if pin_order is not None and not (
        isinstance(pin_order, int) and not isinstance(pin_order, bool)
    ):
        return JSONResponse(
            {'error': 'invalid_pin_order', 'detail': 'pin_order must be an integer'},
            status_code=400,
        )
    if pin_order is not None and pinned is not True:
        return JSONResponse(
            {'error': 'invalid_pin_order', 'detail': 'pin_order requires pinned=True'},
            status_code=400,
        )

    # Validate and translate ttl_minutes → ttl_secs.
    # Client (scheduler_drawer.jsx) sends ttl_minutes; the MCP tool takes ttl_secs.
    # ttl_until is not forwarded — MCP uses ttl_secs, so passing ttl_until verbatim
    # was always a no-op.
    ttl_secs: int | None = None
    if 'ttl_minutes' in body:
        ttl_raw = body['ttl_minutes']
        try:
            ttl_val = float(ttl_raw)  # raises TypeError for None
        except (TypeError, ValueError):
            return JSONResponse(
                {
                    'error': 'invalid_ttl_minutes',
                    'detail': 'ttl_minutes must be a positive number ≤ 1440',
                },
                status_code=400,
            )
        if ttl_val <= 0 or ttl_val > 1440:
            return JSONResponse(
                {
                    'error': 'invalid_ttl_minutes',
                    'detail': 'ttl_minutes must be a positive number ≤ 1440',
                },
                status_code=400,
            )
        ttl_secs = int(round(ttl_val * 60))

    args: dict = {'task_id': task_id, 'project_root': project_root}
    # Forward recognised optional fields; exclude ttl_until (not a MCP param)
    # and ttl_minutes (translated above into ttl_secs).
    for key in ('boost_tier', 'pinned', 'pin_order', 'reserve_now'):
        if key in body:
            args[key] = body[key]
    if ttl_secs is not None:
        args['ttl_secs'] = ttl_secs

    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    return await _mcp_write_proxy(http_client, config, 'set_task_priority_override', args)


@router.post('/api/v2/dashboard/scheduler/clear-override')
async def api_scheduler_clear_override(request: Request) -> JSONResponse:
    """Proxy POST /scheduler/clear-override → clear_task_priority_override MCP tool.

    Without ``fields`` the whole override row is cleared. With ``fields`` each
    named field is cleared by its own call, because the tool clears one
    ``field`` per call; the first response that is not a 200 is returned, else
    the last one.
    """
    try:
        body = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        body = None

    if not isinstance(body, dict):
        return JSONResponse({'error': 'invalid_body'}, status_code=400)

    task_id = body.get('task_id')
    if not isinstance(task_id, str) or not task_id:
        return JSONResponse({'error': 'invalid_task_id'}, status_code=400)

    project_root = body.get('project_root')
    if not isinstance(project_root, str) or not project_root:
        return JSONResponse({'error': 'invalid_project_root'}, status_code=400)

    fields = body.get('fields')
    if fields is not None:
        if not isinstance(fields, list) or not fields:
            return JSONResponse(
                {'error': 'invalid_fields', 'detail': 'fields must be a non-empty list'},
                status_code=400,
            )
        invalid = [f for f in fields if f not in _VALID_CLEAR_FIELDS]
        if invalid:
            return JSONResponse(
                {'error': 'invalid_fields', 'detail': f'unknown fields: {invalid}'},
                status_code=400,
            )

    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    row = {'task_id': task_id, 'project_root': project_root}

    async def clear(args: dict) -> JSONResponse:
        return await _mcp_write_proxy(http_client, config, 'clear_task_priority_override', args)

    if fields is None:
        return await clear(row)
    for field_name in fields[:-1]:
        response = await clear({**row, 'field': _mcp_clear_field(field_name)})
        if response.status_code != 200:
            return response
    return await clear({**row, 'field': _mcp_clear_field(fields[-1])})


def _mcp_clear_field(field_name: str) -> str:
    """The dashboard boundary speaks 'ttl_until' (the row shape); the tool's field is 'ttl'."""
    return 'ttl' if field_name == 'ttl_until' else field_name


@router.post('/api/v2/dashboard/scheduler/reorder-pin-queue')
async def api_scheduler_reorder_pin_queue(request: Request) -> JSONResponse:
    """Proxy POST /scheduler/reorder-pin-queue → reorder_pin_queue MCP tool."""
    try:
        body = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        body = None

    if not isinstance(body, dict):
        return JSONResponse({'error': 'invalid_body'}, status_code=400)

    task_ids = body.get('task_ids')
    if not isinstance(task_ids, list):
        return JSONResponse(
            {'error': 'invalid_task_ids', 'detail': 'task_ids must be a list'}, status_code=400
        )

    # Validate each element at the boundary — the override endpoint enforces
    # str/non-empty for task_id, and reorder should match.  Without this a
    # request like task_ids=[None, {}, []] would proceed past the duplicate
    # check (str() of dissimilar non-string objects rarely collides) and the
    # failure would surface from fused-memory rather than failing fast here.
    if not all(isinstance(t, str) and t for t in task_ids):
        return JSONResponse(
            {'error': 'invalid_task_ids', 'detail': 'task_ids must be non-empty strings'},
            status_code=400,
        )

    project_root = body.get('project_root')
    if not isinstance(project_root, str) or not project_root:
        return JSONResponse({'error': 'invalid_project_root'}, status_code=400)

    if len(task_ids) != len(set(task_ids)):
        return JSONResponse({'error': 'duplicate_task_ids'}, status_code=400)

    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    # reorder_pin_queue forwards MCP results verbatim (no not_found→404 mapping),
    # so the React layer can toast on 'mismatch' without an extra round-trip.
    return await _mcp_write_proxy(
        http_client,
        config,
        'reorder_pin_queue',
        {'ordered_task_ids': task_ids, 'project_root': project_root},
        treat_not_found_as_404=False,
    )


@router.post('/api/v2/dashboard/scheduler/evict-park')
async def api_scheduler_evict_park(request: Request) -> JSONResponse:
    """Proxy POST /scheduler/evict-park → request_park_eviction MCP tool."""
    try:
        body = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        body = None

    if not isinstance(body, dict):
        return JSONResponse({'error': 'invalid_body'}, status_code=400)

    task_id = body.get('task_id')
    if not isinstance(task_id, str) or not task_id:
        return JSONResponse({'error': 'invalid_task_id'}, status_code=400)

    project_root = body.get('project_root')
    if not isinstance(project_root, str) or not project_root:
        return JSONResponse({'error': 'invalid_project_root'}, status_code=400)

    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    # request_park_eviction is a pure enqueue (returns {'requested': True, ...})
    # with no not_found semantics — forward results verbatim like reorder_pin_queue.
    return await _mcp_write_proxy(
        http_client,
        config,
        'request_park_eviction',
        {'task_id': task_id, 'project_root': project_root},
        treat_not_found_as_404=False,
    )
