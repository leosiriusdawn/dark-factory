"""Loud-and-safe MCP envelope parser, plus the quiet envelope readers.

``parse_tool_result`` replaces the silent ``parse_guard_fallthrough`` family
(family A in the remediation doc).  Every abnormal envelope shape it meets
produces a distinct ``logger.warning`` and a non-``None`` ``EnvelopeParseError``,
so its callers can always distinguish "got a value" from "something went wrong".
It builds on ``tool_payload``, the shared locator of a ``tools/call`` body's
value, which reads fastmcp's ``wrap_result`` wrapper and accepts any JSON type.

``tool_text_blocks`` and ``tool_error_text`` are quiet readers: they never log.
They take one level less than ``parse_tool_result`` does: the CallToolResult,
which is the JSON-RPC body's ``result`` member, never the whole body. They find
its text blocks by the same locator ``parse_tool_result`` applies to
``result['result']``, so the readers and the parser cannot disagree on which
blocks hold text.

``McpErrorType`` declares the wire ``error_type`` codes that MCP replies carry
for exceptions, so a code is never derived from a Python class name a refactor
may rename (PRD ``plans/review-all-s14-shared-leaves-prd.md`` decision 9).
``wire_error_type`` resolves an exception's code and ``error_envelope`` renders
the ``{error, error_type}`` reply every MCP boundary answers with.

Public API::

    from shared.mcp_envelope import (
        error_envelope,
        parse_tool_result,
        resolver_failed,
        tool_error_text,
        tool_payload,
        tool_text_blocks,
        tool_write_failure,
        wire_error_type,
        write_failure_reason,
        EnvelopeParseError,
        EnvelopeShape,
        McpErrorType,
    )

The module is intentionally NOT re-exported from ``shared/__init__.py``.
Consumers import via the fully-qualified path (see above), consistent with the
``proc_group``/``config_dir`` sub-module convention.
"""

from __future__ import annotations

import enum
import json
import logging
from collections.abc import Mapping
from typing import Any

__all__ = [
    'error_envelope',
    'parse_tool_result',
    'resolver_failed',
    'tool_error_text',
    'tool_payload',
    'tool_text_blocks',
    'tool_write_failure',
    'wire_error_type',
    'write_failure_reason',
    'EnvelopeParseError',
    'EnvelopeShape',
    'McpErrorType',
]

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# EnvelopeShape — closed set of abnormal shapes
# ---------------------------------------------------------------------------


class EnvelopeShape(enum.StrEnum):
    """Closed set of abnormal MCP envelope shapes.

    Mirrors the ``AgentFailureKind`` pattern in ``cli_invoke.py``.
    """

    NO_TEXT_BLOCK = 'NO_TEXT_BLOCK'
    """No ``type=='text'`` block found in ``result.content``."""

    JSON_DECODE_ERROR = 'JSON_DECODE_ERROR'
    """Text block found but ``json.loads`` raised ``ValueError``/``TypeError``."""

    INNER_NOT_DICT = 'INNER_NOT_DICT'
    """Parsed payload (after ``{data:{…}}`` unwrap) is not a ``dict``."""

    KEY_ABSENT = 'KEY_ABSENT'
    """Inner dict is a dict but the requested key is absent."""

    WRONG_TYPE = 'WRONG_TYPE'
    """``inner[key]`` is present but not an instance of ``expected_type``."""

    RAISED = 'RAISED'
    """An unexpected exception was raised during parsing."""

    IS_ERROR = 'IS_ERROR'
    """``result.isError`` is set; an error reply is never a value."""

    JSON_RPC_ERROR = 'JSON_RPC_ERROR'
    """The JSON-RPC body carries an ``error`` member, so there is no tool result."""


# ---------------------------------------------------------------------------
# McpErrorType — declared wire error codes
# ---------------------------------------------------------------------------


class McpErrorType(enum.StrEnum):
    """Closed set of the wire ``error_type`` codes an exception class declares.

    A class declares its code as ``error_type: ClassVar[McpErrorType]``, and
    ``wire_error_type`` reads it. Each value is the string already on the wire,
    which clients route on, so a value is never renamed: a renamed or
    subclassed exception keeps its code (PRD review-all-s14 I6, B8).
    """

    TASKMASTER = 'TaskmasterError'
    TASK_NOT_FOUND = 'TaskNotFoundError'
    DUPLICATE_CANDIDATE_KEY = 'DuplicateCandidateKeyError'
    LEAKED_ENVELOPE_MARKUP = 'LeakedEnvelopeMarkupError'
    STATUS_WRITE_AUTHORITY = 'StatusWriteAuthorityError'
    DONE_PROVENANCE_WRITE_AUTHORITY = 'DoneProvenanceWriteAuthorityError'
    DEFECT_RECORDS_WRITE_AUTHORITY = 'DefectRecordsWriteAuthorityError'
    DEFERRAL_WRITE_AUTHORITY = 'DeferralWriteAuthorityError'
    CANCEL_REASON_WRITE_AUTHORITY = 'CancelReasonWriteAuthorityError'
    LEGACY_CANCEL_REASON_REFUSED = 'LegacyCancelReasonRefusedError'
    DECLARED_SCOPE_WRITE_AUTHORITY = 'DeclaredScopeWriteAuthorityError'
    PINNED_PRIORITY_REFUSED = 'PinnedPriorityRefusedError'
    RIDER_WRITE_AUTHORITY = 'RiderWriteAuthorityError'
    FOLLOWUP_ITEMS_REFUSED = 'FollowupItemsRefusedError'
    DEPENDENCY_CYCLE = 'DependencyCycle'
    METADATA_NOT_AN_OBJECT = 'MetadataNotAnObjectError'
    METADATA_TOO_DEEP = 'MetadataTooDeepError'
    APPEND_UNSUPPORTED_FIELD = 'AppendUnsupportedFieldError'
    NO_FIELDS_TO_UPDATE = 'NoFieldsToUpdateError'
    DEFECT_WRITE_REFUSED = 'DefectWriteRefused'
    DEFECT_EVENT_INVALID = 'DefectEventInvalid'
    DEFECT_REF_MISMATCH = 'DefectRefMismatch'
    DEFECT_TRANSITION_REFUSED = 'DefectTransitionRefused'
    DEFECT_REFS_NOT_UNIQUE = 'DefectRefsNotUnique'
    STORED_DEFECT_RECORDS_MALFORMED = 'StoredDefectRecordsMalformed'
    DEFECT_TASK_TERMINAL = 'DefectTaskTerminal'
    DEFECT_REF_NOT_LIVE = 'DefectRefNotLive'
    DEFECT_CREATION_REFUSED = 'DefectCreationRefused'
    DUPLICATE_FOLLOWUP_HOLDER = 'DuplicateFollowupHolderError'
    HOLDER_EDGE_STRIP_REFUSED = 'HolderEdgeStripRefusedError'
    FOLLOWUP_HOLDER_PROTECTED = 'FollowupHolderProtectedError'
    HOLDER_PROTECTED = 'HolderProtectedError'
    PROMOTION_DEFERRED = 'PromotionDeferredError'
    WRITE_MODE = 'WriteModeError'
    PATH_HOLD_UNAVAILABLE = 'PathHoldUnavailableError'
    FILES_TO_MODIFY_RETIRED = 'FilesToModifyRetiredError'
    ILLEGAL_TRANSITION = 'IllegalTransitionError'
    STATUS_CENSUS_UNAVAILABLE = 'StatusCensusUnavailable'
    RIDER_MODE_NOT_DELIVERED = 'RiderModeNotDelivered'


def wire_error_type(exc: BaseException) -> str:
    """The wire ``error_type`` code of *exc*.

    The code is the ``McpErrorType`` member that ``type(exc)`` declares as its
    ``error_type`` class attribute, found by normal inheritance, so a subclass
    with no declaration of its own keeps its parent's code. Anything else (no
    attribute, a plain ``str``, a property, an instance attribute) falls back
    to the class name. That fallback is an open set no client may route on.
    """
    declared = getattr(type(exc), 'error_type', None)
    if isinstance(declared, McpErrorType):
        return declared.value
    return type(exc).__name__


def error_envelope(exc: BaseException) -> dict[str, str]:
    """The ``{error, error_type}`` reply an MCP boundary answers for *exc*; both values are plain ``str``.

    ``error`` is never empty: a message-less exception renders its class name,
    so ``write_failure_reason`` can never read a rendered refusal as a success.
    """
    return {'error': str(exc) or type(exc).__name__, 'error_type': wire_error_type(exc)}


# ---------------------------------------------------------------------------
# EnvelopeParseError
# ---------------------------------------------------------------------------


class EnvelopeParseError(Exception):
    """Raised (or returned) whenever ``parse_tool_result`` cannot produce a value.

    Attributes:
        shape: The ``EnvelopeShape`` member that describes the failure.
        key: The key that was being looked up when the failure occurred.
        payload_prefix: A bounded (≤200 char) repr of the relevant payload
            fragment, suitable for log messages.
    """

    def __init__(self, shape: EnvelopeShape, *, key: str | None, payload_prefix: str) -> None:
        self.shape = shape
        self.key = key
        self.payload_prefix = payload_prefix
        super().__init__(f'MCP envelope parse error: shape={shape!r} key={key!r}')


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _fail(
    shape: EnvelopeShape,
    key: str | None,
    payload: Any,
) -> tuple[None, EnvelopeParseError]:
    """Emit ONE distinct WARNING and return ``(None, EnvelopeParseError(…))``."""
    prefix = repr(payload)[:200]
    logger.warning(
        'MCP envelope parse failed (shape=%s, key=%r): %s',
        shape,
        key,
        prefix,
    )
    err = EnvelopeParseError(shape, key=key, payload_prefix=prefix)
    return None, err


# ---------------------------------------------------------------------------
# Text blocks of a tool result — the quiet readers
# ---------------------------------------------------------------------------


def _text_content_blocks(reply: Mapping[str, Any]) -> tuple[dict[str, Any], ...]:
    """The ``type=='text'`` blocks of a CallToolResult, in order; none when ``content`` is missing, null or not a list."""
    content = reply.get('content')
    if not isinstance(content, list):
        return ()
    return tuple(b for b in content if isinstance(b, dict) and b.get('type') == 'text')


def tool_text_blocks(reply: Mapping[str, Any]) -> tuple[str, ...]:
    """The text of each ``text`` content block of the CallToolResult *reply*, in order.

    *reply* is the JSON-RPC body's ``result`` member. A *reply* whose ``content``
    is missing, null or not a list carries no text, so the whole body yields ().
    """
    return tuple(str(block.get('text', '')) for block in _text_content_blocks(reply))


def tool_error_text(reply: Mapping[str, Any]) -> str | None:
    """The error prose of a tool-level failure, or None if the tool succeeded.

    An MCP tool reports its own failure in the response body, as a
    well-formed envelope carrying ``isError``, not by breaking the transport.
    Nothing about that envelope's shape says it failed, so a reader that
    checks only the shape would take the error prose for a result.

    *reply* is the CallToolResult, the JSON-RPC body's ``result`` member,
    which is where ``isError`` lives. The whole body has no ``isError``, so
    passing it yields None and a failure would read as success.
    """
    if not reply.get('isError'):
        return None
    texts = tool_text_blocks(reply)
    return texts[0] if texts else ''


# ---------------------------------------------------------------------------
# parse_tool_result
# ---------------------------------------------------------------------------


def _wraps_result(reply: Mapping[str, Any]) -> bool:
    """Whether fastmcp flagged *reply*'s ``structuredContent`` as a ``{'result': value}`` wrapper."""
    meta = reply.get('_meta')
    fastmcp_meta = meta.get('fastmcp') if isinstance(meta, dict) else None
    return isinstance(fastmcp_meta, dict) and bool(fastmcp_meta.get('wrap_result'))


def _tool_payload(body: Any, key: str | None) -> tuple[Any, EnvelopeParseError | None]:
    """``tool_payload``, naming *key* in any failure it reports."""
    if not isinstance(body, dict):
        return _fail(EnvelopeShape.NO_TEXT_BLOCK, key, body)
    if body.get('error') is not None:
        return _fail(EnvelopeShape.JSON_RPC_ERROR, key, body)
    reply = body.get('result')
    if not isinstance(reply, dict):
        return _fail(EnvelopeShape.NO_TEXT_BLOCK, key, body)
    if reply.get('isError'):
        return _fail(EnvelopeShape.IS_ERROR, key, reply)

    structured = reply.get('structuredContent')
    if isinstance(structured, dict):
        if 'result' in structured and _wraps_result(reply):
            return structured['result'], None
        return structured, None

    blocks = _text_content_blocks(reply)
    if not blocks:
        return _fail(EnvelopeShape.NO_TEXT_BLOCK, key, body)
    raw_text = blocks[0].get('text', '')
    try:
        return json.loads(raw_text), None
    except (ValueError, TypeError):
        return _fail(EnvelopeShape.JSON_DECODE_ERROR, key, raw_text)


def tool_payload(body: Any) -> tuple[Any, EnvelopeParseError | None]:
    """The tool's value in the JSON-RPC *body* of a ``tools/call``, of any JSON type.

    This is the shared locator of that value; ``parse_tool_result`` builds on it.
    It is not yet the only one: ``orchestrator/src/orchestrator/tool_rejection.py::_decoded_payload``
    and ``orchestrator/src/orchestrator/t3_mcp_client.py::_tool_result`` still
    restate an older rule that ignores ``wrap_result``.
    In order:

    1. a *body* that is not a dict fails ``NO_TEXT_BLOCK``;
    2. a JSON-RPC ``error`` member fails ``JSON_RPC_ERROR``;
    3. a ``result`` member that is not a dict fails ``NO_TEXT_BLOCK``;
    4. ``result.isError`` fails ``IS_ERROR``, whatever the reply's text says;
    5. a dict ``result.structuredContent`` is the value. When fastmcp flags it
       with ``result._meta.fastmcp.wrap_result``, as it does for a tool whose
       return annotation is not a plain object, the value is its ``'result'``
       member; a list, an empty one included, arrives that way;
    6. otherwise the value is ``json.loads`` of the first ``type=='text'``
       block: ``NO_TEXT_BLOCK`` when there is none, ``JSON_DECODE_ERROR`` when
       it does not parse.

    Unlike ``parse_tool_result``, it does not unwrap a top-level
    ``{data: {...}}`` and does not require a dict.

    Each failure logs exactly one WARNING and returns
    ``(None, EnvelopeParseError)``. A JSON ``null`` value returns
    ``(None, None)``, so the ``value is None`` iff ``err is not None``
    invariant of ``parse_tool_result`` does NOT hold here: branch on *err*.
    """
    return _tool_payload(body, None)


def parse_tool_result(
    result: Any,
    key: str | None,
    expected_type: type | tuple[type, ...],
) -> tuple[Any | None, EnvelopeParseError | None]:
    """Extract *key* from a standard MCP tool-result envelope.

    **Standard mode** (``key`` is a non-``None`` string):

    Returns ``(value, None)`` **only** when:
    - ``tool_payload(result)`` locates the payload: *result* is a dict with no
      JSON-RPC ``error`` member (``JSON_RPC_ERROR``) and whose
      ``result.isError`` is not set (``IS_ERROR``) — both are checked before
      anything else, so an error reply is never a value — and the payload is
      ``result.structuredContent`` when that is a dict (its ``'result'``
      member when fastmcp flags ``_meta.fastmcp.wrap_result``), or otherwise
      ``json.loads`` of the first ``type=='text'`` block's ``text``,
    - the payload (after optional ``{data:{…}}`` unwrap) is a dict,
    - *key* is present in that dict, and
    - ``isinstance(inner[key], expected_type)`` holds.

    **Whole-inner-dict mode** (``key=None``):

    Returns ``(inner, None)`` after the ``{data:{…}}`` unwrap step, provided
    the inner payload is a dict and ``isinstance(inner, expected_type)`` holds
    (callers should pass ``expected_type=dict``; a mismatched type fails with
    ``WRONG_TYPE``).  ``KEY_ABSENT`` does not apply — the entire inner dict is
    returned as-is.  ``JSON_RPC_ERROR``, ``IS_ERROR``, ``NO_TEXT_BLOCK``,
    ``JSON_DECODE_ERROR``, ``INNER_NOT_DICT``, ``WRONG_TYPE``, and ``RAISED``
    still fail loud.

    For **every** other outcome (including non-raising malformed payloads)
    exactly **one** ``logger.warning`` is emitted naming the shape, and the
    tuple ``(None, EnvelopeParseError(shape=…, …))`` is returned.

    The invariant ``err is not None`` whenever ``value is None`` (and vice
    versa) is guaranteed — callers may branch on ``err is not None`` safely.

    When ``structuredContent`` is not a dict, only the first ``type=='text'``
    block is read.
    """
    try:
        data, err = _tool_payload(result, key)
        if err is not None:
            return None, err

        # --- {data:{…}} unwrap -------------------------------------------------
        if isinstance(data, dict) and isinstance(data.get('data'), dict):
            inner = data['data']
        else:
            inner = data

        # --- inner must be a dict ----------------------------------------------
        if not isinstance(inner, dict):
            return _fail(EnvelopeShape.INNER_NOT_DICT, key, inner)

        # --- whole-inner-dict mode: key=None returns the entire inner dict -----
        if key is None:
            # Validate expected_type so the parameter retains meaning even when
            # key=None.  inner is already guaranteed a dict by the INNER_NOT_DICT
            # guard above, but an incorrect expected_type (e.g. list) would slip
            # through silently without this check.
            if not isinstance(inner, expected_type):
                return _fail(EnvelopeShape.WRONG_TYPE, key, inner)
            return inner, None

        # --- key presence (membership test — NOT .get) -------------------------
        if key not in inner:
            return _fail(EnvelopeShape.KEY_ABSENT, key, inner)

        # --- type check --------------------------------------------------------
        value = inner[key]
        if not isinstance(value, expected_type):
            return _fail(EnvelopeShape.WRONG_TYPE, key, value)

        return value, None

    except Exception as exc:  # catch-all for unexpected exceptions
        prefix = repr(exc)[:200]
        logger.warning(
            'MCP envelope parse raised unexpected exception (shape=%s, key=%r): %s',
            EnvelopeShape.RAISED,
            key,
            prefix,
        )
        err = EnvelopeParseError(EnvelopeShape.RAISED, key=key, payload_prefix=prefix)
        err.__cause__ = exc
        return None, err


# ---------------------------------------------------------------------------
# resolver_failed
# ---------------------------------------------------------------------------


def resolver_failed(value: Any, err: Exception | None) -> bool:
    """Fail-safe-WAIT predicate for MCP resolver results.

    Returns ``True`` iff *err* is not ``None`` **or** *value* is falsy.

    An empty resolution (``{}`` / ``[]`` / ``None`` with ``err=None``) is
    conservatively treated as *not yet usable* — the caller should warn and
    wait/retry rather than proceeding.  This is distinct from a fail-CLOSED
    gate: it is non-destructive (the next scheduler tick re-resolves).

    This function is a pure predicate — it emits **no** log records.  The
    caller is responsible for logging and deciding whether to escalate.

    Truth table::

        ({'a': 1}, None)  → False   # got a value, no error
        ({},       None)  → True    # empty → wait
        (None,     None)  → True    # falsy → wait
        (anything, <err>) → True    # error present → wait/escalate
    """
    return err is not None or not value


# ---------------------------------------------------------------------------
# write_failure_reason
# ---------------------------------------------------------------------------


def _clip(value: Any) -> str:
    return repr(value)[:200]


def write_failure_reason(reply: object) -> str | None:
    """Return why *reply* is not a successful write, or ``None`` iff it is one.

    *reply* is the tool's own reply — ``parse_tool_result(body, None, dict)``'s
    value — never the JSON-RPC envelope.  ``@mcp_tool_errors`` turns every
    server-side exception into an ordinary reply, so a rejection arrives here
    as a dict.  ``success`` defaults to True because ``update_task`` answers
    with the updated record, which carries no ``success`` key.
    """
    if not isinstance(reply, dict):
        return f'server reply was not a dict: {type(reply).__name__}: {_clip(reply)}'
    if not reply:
        return 'server reply was empty ({}) — it carries no positive write signal'
    if reply.get('error'):
        error_type = reply.get('error_type')
        named = f'{error_type}: ' if error_type else ''
        return f'server returned an error: {named}{reply["error"]}'
    if not reply.get('success', True):
        detail = reply.get('error_type') or reply.get('message') or _clip(reply)
        return f'server reported failure: {detail}'
    return None


def tool_write_failure(body: object) -> str | None:
    """Return why the JSON-RPC *body* of a write tool call is not a successful write, or ``None`` iff it is one.

    *body* is the whole JSON-RPC body, as ``Scheduler.dispatch_tool`` returns it.
    A body that carries no tool reply is a failure; otherwise the tool's reply
    is judged by ``write_failure_reason``.
    """
    reply, envelope_error = parse_tool_result(body, None, dict)
    if envelope_error is not None:
        return f'reply was not a tool result: {envelope_error}'
    return write_failure_reason(reply)
