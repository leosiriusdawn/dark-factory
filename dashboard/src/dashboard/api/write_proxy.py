"""The dashboard's operator write routes, each one fused-memory MCP tool call.

Every route here takes a typed request body and then proxies exactly one tool
call (one per named field for clear-override) through ``_mcp_write_proxy``.
A failure that proves the request never reached the server fails over to the
next fused-memory URL; any other failure answers 502
``fused_memory_outcome_unknown`` with no retry, because every URL reaches the
same store and none of these tools is idempotent (DESIGN.md "Curator Tickets
& Routing Invariant").

Each body is a frozen pydantic model that refuses undeclared fields and never
coerces a value: every field is a Strict type, so ``'yes'`` is not a bool and
``'5'`` is not an int. Strictness is per field rather than model-wide because
FastAPI validates a body in pydantic's python mode, where a model-wide
``strict=True`` would also refuse a JSON string for a non-``str`` field. A
scheduler write must also name a project root this dashboard serves. Every
refusal, from a model or from ``_require_configured_root``, is FastAPI's one
422 validation shape, answered before fused-memory is dialed.
"""

from __future__ import annotations

import logging
from collections import Counter
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Self

import httpx
from fastapi import APIRouter, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    field_validator,
    model_validator,
)
from shared.task_priorities import PriorityTier, pinned_storage_refusal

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


# ---------------------------------------------------------------------------
# Request bodies
# ---------------------------------------------------------------------------

NonEmptyStr = Annotated[StrictStr, Field(min_length=1)]


class _WriteBody(BaseModel):
    """A write route's body: an undeclared field is refused, and a parsed body is immutable.

    Every route sends its tool ``body.tool_arguments()``. By default that is the
    body's supplied fields, spelled as the tool spells them; a body whose
    spelling differs from the tool's overrides it and owns that translation.
    """

    model_config = ConfigDict(extra='forbid', frozen=True)

    def tool_arguments(self) -> dict[str, object]:
        """The route's tool arguments: every field supplied, under its own name."""
        return self.model_dump(mode='json', exclude_none=True)


class _ProjectScoped(_WriteBody):
    """A body that acts on one project's scheduler, named by its root."""

    project_root: NonEmptyStr


class _TaskTarget(_ProjectScoped):
    """A body that acts on one task in one project."""

    task_id: NonEmptyStr


class OverrideBody(_TaskTarget):
    """POST /scheduler/override: the override fields to set; an omitted or null one is left alone.

    ``ttl_minutes`` is the drawer's spelling. The tool takes ``ttl_secs``, so
    :meth:`tool_arguments` translates it and the drawer's name never reaches
    fused-memory.
    """

    boost_tier: PriorityTier | None = None
    pinned: StrictBool | None = None
    reserve_now: StrictBool | None = None
    pin_order: StrictInt | None = None
    ttl_minutes: Annotated[StrictFloat, Field(gt=0, le=1440)] | None = None

    @field_validator('boost_tier', mode='before')
    @classmethod
    def _refuse_pinned_tier(cls, value: object) -> object:
        """``pinned`` is an effective-only tier: a pin is set with ``pinned=True``, never stored."""
        refusal = pinned_storage_refusal('boost_tier', value)
        if refusal is not None:
            raise ValueError(refusal)
        return value

    @model_validator(mode='after')
    def _pin_order_needs_pinned(self) -> Self:
        if self.pin_order is not None and self.pinned is not True:
            raise ValueError('pin_order requires pinned=True')
        return self

    def tool_arguments(self) -> dict[str, object]:
        """set_task_priority_override's arguments: the fields supplied, ttl_minutes as ttl_secs."""
        args = self.model_dump(mode='json', exclude_none=True, exclude={'ttl_minutes'})
        if self.ttl_minutes is not None:
            args['ttl_secs'] = round(self.ttl_minutes * 60)
        return args


class ClearableField(StrEnum):
    """An override field clear-override clears, spelled the way a scheduler row spells it."""

    BOOST_TIER = 'boost_tier'
    PINNED = 'pinned'
    RESERVE_NOW = 'reserve_now'
    TTL_UNTIL = 'ttl_until'

    @property
    def tool_field(self) -> str:
        """The ``field`` clear_task_priority_override takes for this one.

        The one place the row's ``ttl_until`` becomes the tool's ``ttl``; every
        other field is spelled the same on both sides.
        """
        return 'ttl' if self is ClearableField.TTL_UNTIL else self.value


class ClearOverrideBody(_TaskTarget):
    """POST /scheduler/clear-override: the fields to clear, or the whole row when omitted."""

    fields: Annotated[tuple[ClearableField, ...], Field(min_length=1)] | None = None

    def tool_arguments(self) -> dict[str, object]:
        """clear_task_priority_override's arguments for the row, without ``fields``.

        The tool clears one ``field`` per call, so the route adds each named
        field's :attr:`ClearableField.tool_field` to these, one call per field.
        """
        return self.model_dump(mode='json', exclude_none=True, exclude={'fields'})


class ReorderPinQueueBody(_ProjectScoped):
    """POST /scheduler/reorder-pin-queue: one project's pinned tasks, in their new order."""

    task_ids: tuple[NonEmptyStr, ...]

    @field_validator('task_ids')
    @classmethod
    def _refuse_repeated_ids(cls, task_ids: tuple[str, ...]) -> tuple[str, ...]:
        repeated = sorted(task_id for task_id, n in Counter(task_ids).items() if n > 1)
        if repeated:
            raise ValueError(f'task_ids names each pinned task once; repeated: {repeated}')
        return task_ids

    def tool_arguments(self) -> dict[str, object]:
        """reorder_pin_queue's arguments."""
        return {'ordered_task_ids': list(self.task_ids), 'project_root': self.project_root}


class EvictParkBody(_TaskTarget):
    """POST /scheduler/evict-park: the task whose park the scheduler should evict."""


class CancelTicketBody(_WriteBody):
    """POST /curator/cancel: the curator ticket to cancel."""

    ticket_id: Annotated[StrictStr, Field(pattern=r'^tkt_')]


def _require_configured_root(config: DashboardConfig, project_root: str) -> None:
    """Refuse a scheduler write naming a project root this dashboard does not serve.

    Raised as FastAPI's own ``RequestValidationError``, located at the body's
    ``project_root``, so this refusal has the same 422 shape as every
    body-model refusal.
    """
    configured = config.all_project_roots
    if Path(project_root) in configured:
        return
    raise RequestValidationError([
        {
            'type': 'project_root_not_configured',
            'loc': ('body', 'project_root'),
            'msg': (
                f'project_root {project_root!r} is not a project this dashboard serves; '
                f'configured roots: {[str(root) for root in configured]}'
            ),
            'input': project_root,
        },
    ])


# ---------------------------------------------------------------------------
# The proxy
# ---------------------------------------------------------------------------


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

    Validation is done before this is reached, by the route's body model and
    ``_require_configured_root``; *args* is the body's ``tool_arguments()``.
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


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


@router.post('/api/v2/dashboard/curator/cancel')
async def api_curator_cancel(body: CancelTicketBody, request: Request) -> JSONResponse:
    """Proxy POST /curator/cancel → fused-memory cancel_ticket MCP tool.

    Accepts ``{"ticket_id": "tkt_..."}`` and returns the tool's response
    verbatim.  Status-code mapping:
      - an invalid body              → 422
      - ``error == 'not_found'``    → 404
      - network / transport errors  → 502
      - everything else             → 200
    """
    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client

    # Each ticket lives on exactly one fused-memory instance, so not_found from
    # the first reachable URL is authoritative and short-circuits the fan-out
    # as a 404. Rationale: DESIGN.md → "Curator Tickets & Routing Invariant".
    return await _mcp_write_proxy(
        http_client,
        config,
        'cancel_ticket',
        body.tool_arguments(),
        treat_not_found_as_404=True,
    )


@router.post('/api/v2/dashboard/scheduler/override')
async def api_scheduler_override(body: OverrideBody, request: Request) -> JSONResponse:
    """Proxy POST /scheduler/override → set_task_priority_override MCP tool."""
    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    _require_configured_root(config, body.project_root)
    return await _mcp_write_proxy(
        http_client, config, 'set_task_priority_override', body.tool_arguments(),
    )


@router.post('/api/v2/dashboard/scheduler/clear-override')
async def api_scheduler_clear_override(
    body: ClearOverrideBody, request: Request,
) -> JSONResponse:
    """Proxy POST /scheduler/clear-override → clear_task_priority_override MCP tool.

    Without ``fields`` the whole override row is cleared. With ``fields`` each
    named field is cleared by its own call, because the tool clears one
    ``field`` per call; the first response that is not a 200 is returned, else
    the last one.
    """
    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    _require_configured_root(config, body.project_root)
    row = body.tool_arguments()

    async def clear(args: dict) -> JSONResponse:
        return await _mcp_write_proxy(http_client, config, 'clear_task_priority_override', args)

    if body.fields is None:
        return await clear(row)
    *leading, last = body.fields
    for field in leading:
        response = await clear({**row, 'field': field.tool_field})
        if response.status_code != 200:
            return response
    return await clear({**row, 'field': last.tool_field})


@router.post('/api/v2/dashboard/scheduler/reorder-pin-queue')
async def api_scheduler_reorder_pin_queue(
    body: ReorderPinQueueBody, request: Request,
) -> JSONResponse:
    """Proxy POST /scheduler/reorder-pin-queue → reorder_pin_queue MCP tool."""
    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    _require_configured_root(config, body.project_root)
    # reorder_pin_queue forwards MCP results verbatim (no not_found→404 mapping),
    # so the React layer can toast on 'mismatch' without an extra round-trip.
    return await _mcp_write_proxy(
        http_client,
        config,
        'reorder_pin_queue',
        body.tool_arguments(),
        treat_not_found_as_404=False,
    )


@router.post('/api/v2/dashboard/scheduler/evict-park')
async def api_scheduler_evict_park(body: EvictParkBody, request: Request) -> JSONResponse:
    """Proxy POST /scheduler/evict-park → request_park_eviction MCP tool."""
    config: DashboardConfig = request.app.state.config
    http_client: httpx.AsyncClient = request.app.state.http_client
    _require_configured_root(config, body.project_root)
    # request_park_eviction is a pure enqueue (returns {'requested': True, ...})
    # with no not_found semantics — forward results verbatim like reorder_pin_queue.
    return await _mcp_write_proxy(
        http_client,
        config,
        'request_park_eviction',
        body.tool_arguments(),
        treat_not_found_as_404=False,
    )
