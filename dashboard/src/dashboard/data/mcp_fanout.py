"""Shared MCP fan-out idioms: first-success failover and a short-TTL cache.

Two patterns recur across the dashboard's MCP data-fetchers
(``dashboard.data.memory``, ``dashboard.data.tasks``, and — imminently —
``dashboard.data.scheduler``/``metrics``/``app``/``merge_queue``):

1. **Fan-out-with-failover** (:func:`first_success`) — call an MCP tool on
   each configured fused-memory URL in order, returning the first success;
   on a transport error or a "soft failure" (a malformed/errored MCP result,
   signalled by the caller raising ``ValueError``) invalidate that URL's
   cached session (``mcp_client.py::invalidate_session``) and fall through
   to the next URL. If every URL fails,
   return a caller-defined offline sentinel built from the collected
   per-URL error strings.

2. **Single-flight short-TTL cache** (:class:`TTLCache`) — memoize an
   expensive async refresh for a few seconds so concurrent/rapid callers
   collapse onto one in-flight refresh instead of hammering MCP.

Both are extracted here from their original call sites so new consumers
do not have to re-derive the failover/caching discipline from scratch.

The extraction is behavior-preserving for ``dashboard.data.memory``, whose
``_first_success`` already invalidated the failing session on both
transport errors and ``ValueError``. For ``dashboard.data.tasks`` it is
behavior-preserving *except* for one intentional normalization: a "soft
failure" (a malformed/errored MCP result) previously fell through to the
next URL with a bare ``continue`` and no session teardown, whereas now it
is signalled by raising ``ValueError`` from within ``call``, which
``first_success`` treats the same as a transport error — including
invalidating that URL's cached session. This is a deliberate unification
with memory.py's pre-existing behavior, not a regression: re-initializing
a session after a soft failure is cheap and strictly more conservative,
and no caller depends on the session surviving one.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable, Sequence
from enum import StrEnum
from typing import TypeVar

import httpx
from shared.streak import KeyedStreaks

from dashboard.data import mcp_client
from dashboard.project_labels import ProjectLabels

logger = logging.getLogger(__name__)

V = TypeVar('V')


# ── per-URL failure log policy (task 3871) ──────────────────────────
#
# A fan-out failure must leave a journal trace (the dashboard runs at the
# default WARNING root level, so DEBUG means a total outage is invisible —
# task 1814's class of bug), but it must NOT become a log flood. first_success
# sits on ~8 hot paths and the UI polls every 2s, so a *sustained* outage at
# one-WARNING-per-failure would emit hundreds of identical lines per minute,
# indefinitely — burying the very signal it is trying to preserve.
#
# Policy: WARNING on TRANSITION (the first failure of a streak, and again on
# recovery), DEBUG for the repeats in between, plus a bounded heartbeat every
# _FANOUT_REWARN_EVERY consecutive failures so an outage that outlives log
# rotation still leaves a trace. Streaks are keyed per (log_label, url), so
# each path/endpoint pair reports independently.
_FANOUT_REWARN_EVERY = 500

_failure_streaks: KeyedStreaks[tuple[str, str]] = KeyedStreaks(threshold=1)


# ── the one fan-out failure tuple ───────────────────────────────────
#
# Membership means "this URL failed: record it, drop its session, move on".
# Every fan-out site catches exactly this tuple, so it is the one definition
# of a fan-out failure.
#
# Members:
#   ``httpx.TransportError`` — the request never completed on the wire:
#     connect, read, write and protocol failures, and every
#     ``httpx.TimeoutException``.
#   ``httpx.HTTPStatusError`` — the server answered with an error status.
#   ``TimeoutError`` (the BUILTIN) — a whole-operation expiry
#     (:func:`call_with_deadline`). It is not an ``httpx.TimeoutException``.
#   ``ValueError`` — a caller-detected bad reply (a structured MCP error, an
#     empty or malformed result) that ``call`` raises to signal fall-through.
#     :class:`PreformattedFanoutError` subclasses it.
#   ``OSError`` — a socket-level failure that reached us outside httpx's
#     wrapping, e.g. ``ConnectionResetError``.
FANOUT_FAILURE_EXCEPTIONS: tuple[type[Exception], ...] = (
    httpx.TransportError,
    httpx.HTTPStatusError,
    TimeoutError,
    ValueError,
    OSError,
)

# The transport failures raised before a request byte leaves the client: no
# connection was established, the connect timed out, or no pool slot was ever
# acquired. Only these prove a mutating call was not delivered.
_UNDELIVERED_FAILURES: tuple[type[Exception], ...] = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.PoolTimeout,
)


def _real_failure(exc: BaseException) -> BaseException:
    """The failure *exc* stands for.

    A :class:`PreformattedFanoutError` stands for its cause, but only when that
    cause is itself a :data:`FANOUT_FAILURE_EXCEPTIONS` member. A wrapper with
    no cause, or raised ``from`` a non-member, stands for itself: it is a
    ``ValueError``, so :func:`first_success` already treated it as a bad reply,
    and the classification must agree with that.
    """
    if isinstance(exc, PreformattedFanoutError) and isinstance(
        exc.__cause__, FANOUT_FAILURE_EXCEPTIONS,
    ):
        return exc.__cause__
    return exc


def _delivery_ruled_out(exc: BaseException) -> bool:
    return isinstance(_real_failure(exc), _UNDELIVERED_FAILURES)


class FanoutFailureKind(StrEnum):
    """What kind of fan-out failure one URL's attempt was."""

    DEADLINE = 'deadline'
    UNREACHABLE = 'unreachable'
    BAD_REPLY = 'bad_reply'


def classify_fanout_failure(exc: BaseException) -> FanoutFailureKind:
    """Name the kind of *exc*, a member of :data:`FANOUT_FAILURE_EXCEPTIONS`.

    A :class:`PreformattedFanoutError` is classified by its cause when that
    cause is a member, else as the bad reply it is. The kind is
    decided deadline first, because the builtin ``TimeoutError`` is an
    ``OSError`` and ``httpx.TimeoutException`` is a ``TransportError``; then a
    ``ValueError`` is a bad reply, and every other member is unreachable. An
    exception outside the tuple is not a fan-out failure and raises
    ``TypeError``.
    """
    subject = _real_failure(exc)
    if not isinstance(subject, FANOUT_FAILURE_EXCEPTIONS):
        raise TypeError(
            f'{type(subject).__name__} is not a fan-out failure: {subject!r}',
        )
    if isinstance(subject, (TimeoutError, httpx.TimeoutException)):
        return FanoutFailureKind.DEADLINE
    if isinstance(subject, ValueError):
        return FanoutFailureKind.BAD_REPLY
    return FanoutFailureKind.UNREACHABLE


# ── per-URL whole-operation deadline (task 4958) ────────────────────
#
# DERIVATION, not a guessed threshold — and derived from the worst closure
# :func:`first_success` SUPPORTS, not from the simplest one. Its contract
# admits "a coroutine performing several paired calls against that URL", and
# ``scheduler::collect_scheduler_state``'s ``_call`` is exactly that: one
# ``get_scheduler_state`` plus two ``get_scheduler_events``. Against a COLD
# session that is FIVE posts — ``initialize`` and
# ``notifications/initialized``, then three ``tools/call`` — each at
# ``mcp_client.mcp_tool_call``'s 10s per-request default, so 50s is the worst
# LEGITIMATE cost of a supported closure. 75.0 adds 50% margin for server
# think time so a slow-but-healthy endpoint is never converted into a false
# offline sentinel — for the scheduler that sentinel is ``(None, [], [])``,
# i.e. the whole scheduler tab blanks out, and because that fan-out runs
# per-project under ``asyncio.gather`` it would bite hardest on the
# multi-project dashboards that are already slowest.
#
# (This was 45.0 as first written, derived from the three-post SINGLE-tool-call
# case; that is below the 50s above, so the scheduler's legitimate worst case
# sat outside the budget. Raised under review, task 4958.)
#
# Deliberately ABOVE the dashboard suite's ``timeout = 60`` pytest-timeout ini
# value, which the 45.0 derivation had tried to stay under. The consequence is
# accepted, not mitigated by shrinking an operator-facing backstop to fit the
# test harness' clock: no test waits on this constant — every one either passes
# an explicit ``per_url_timeout`` or monkeypatches this name (which works
# because it is resolved at CALL time, see :func:`call_with_deadline`) — so the
# only thing 60s would buy is a prettier failure for a hypothetical future test
# that forgot to.
#
# This is a BACKSTOP, not a latency target: it is ~950x below the 19.8h hang
# that motivated it, and callers needing tight latency pass a tighter
# ``per_url_timeout`` (metrics.py does, at ``enclosing_deadline`` of 5s).
_DEFAULT_PER_URL_DEADLINE_SECONDS = 75.0

# ── why a per-HTTP-request budget cannot bound the operation ────────
#
# Recording the measurement (httpx 0.28.1 / httpcore 1.0.9) so a future reader
# does not re-derive it and conclude the deadline above is redundant with
# ``mcp_tool_call``'s ``timeout``. It is not — that budget is per REQUEST, and
# even one request is not fully bounded by it:
#
# 1. ``read`` bounds each individual socket read, NOT the whole response body.
#    ``httpcore._async.http11::HTTP11Connection._receive_response_headers`` and
#    ``::_receive_response_body`` each resolve ``timeouts.get('read', None)``
#    once and then call ``_receive_event(timeout=timeout)`` inside a
#    ``while True`` loop; ``::_receive_event`` in turn hands that same value to
#    every individual ``self._network_stream.read(...)``. So the budget is
#    re-armed per socket read, and a peer emitting one byte just inside each
#    read window keeps the request alive indefinitely with the budget never
#    firing. This is not exotic on this transport: ``mcp_client``'s ``McpSession``
#    sends ``shared.mcp_post.MCP_POST_HEADERS``, whose ``Accept`` is
#    ``application/json, text/event-stream``, and ``client.post`` reads the
#    FULL body, so an SSE response the server never closes parks
#    ``resp.text`` forever under a per-request budget that is behaving
#    exactly as documented.
# 2. ``httpcore._async.connection::AsyncHTTPConnection.handle_async_request``
#    acquires ``self._request_lock`` (an ``anyio.Lock``) with NO timeout; only
#    the ``_connect`` inside it is budgeted.
#
# Layered on top of that, a COLD session performs three posts (see
# :func:`mcp_client.mcp_tool_call`), each with its own budget. Hence the
# whole-operation deadline above, applied per URL.
#
# ── why there is deliberately NO per-endpoint pool cap ──────────────
#
# Investigated under task 4958 and rejected. The pool-pinning risk is a
# CONSEQUENCE of the unbounded hang, not an independent defect: with every leg
# now bounded, a wedged endpoint pins at most (concurrent pollers) connections
# for at most the deadline, after which ``asyncio.wait_for`` cancels the
# request and httpcore's ``except BaseException`` in
# ``httpcore._async.connection_pool::AsyncConnectionPool.handle_async_request``
# removes the pool request and closes the connection. That sits well inside
# ``app::_build_http_limits``' ``max(100, 4 * 3 * endpoints)`` ceiling.
# Conversely a per-endpoint semaphore would add a NEW queueing layer whose
# acquisition is itself unbounded — reintroducing this exact bug class one
# level down — and would require editing ``app.py`` for no measured benefit.
#
# ── why the deadline is default-on ──────────────────────────────────
#
# Most live :func:`first_success` call sites carry no enclosing deadline of
# their own — measured under task 4958: ``app::_mcp_write_proxy`` (the
# ``cancel_ticket`` and scheduler write proxy), the three ``tasks`` sites, and
# ``scheduler``'s. Those unwrapped sites are precisely the ones that could park forever, and they are
# outside this module — so an opt-in parameter would have left the hole open
# for exactly the population it exists to protect.


class PreformattedFanoutError(ValueError):
    """A fan-out failure whose message is ALREADY a rendered ``'Type: message'``.

    :func:`first_success` renders every caught exception through
    :func:`describe_exc`, which unconditionally prepends
    ``type(exc).__name__``. A call site that has already formatted the *real*
    cause — because it caught it, logged it, and re-raised to signal
    fall-through — therefore reached the operator doubled:
    ``'ValueError: ConnectError: refused'`` in the ``cancel_ticket`` 502
    ``detail`` and in the dashboard's offline pill. Raise this instead of a
    bare ``ValueError`` when the message you pass is final.

    Subclassing ``ValueError`` (rather than adding a new type to
    ``first_success``'s catch tuple) keeps control flow and every caller's own
    ``except ValueError`` unchanged. A marker type is used rather than having
    ``describe_exc`` sniff the message for an existing ``'Type: message'``
    shape because sniffing is a heuristic on operator-visible text: any
    legitimate message whose first token happened to look like an identifier
    followed by ``': '`` would be silently stripped of its real type name,
    with no way for a call site to opt out.

    Raise it ``from`` the real cause: :func:`first_success` reads
    ``__cause__`` to decide whether delivery was ruled out.
    """


def describe_exc(exc: BaseException) -> str:
    """Render *exc* as ``'Type: message'``, or just ``'Type'`` when empty.

    Several exceptions on this path stringify to ``''`` — most importantly
    ``httpx.PoolTimeout``, which means the shared client's *own* connection
    pool is saturated rather than the server being down. Formatting with a
    bare ``str(exc)`` turns those into content-free log lines ("failed for
    <url>: ") and content-free offline pills; always naming the type keeps
    client-side saturation distinguishable from a genuinely dead endpoint.

    A non-empty :class:`PreformattedFanoutError` is the one exception: its
    message is already a rendered cause, so it is returned verbatim rather
    than gaining a second prefix. An *empty* one still falls through to the
    generic path above, so opting in can never reintroduce the content-free
    line this function exists to prevent.
    """
    text = str(exc)
    if isinstance(exc, PreformattedFanoutError) and text:
        return text
    return f'{type(exc).__name__}: {text}' if text else type(exc).__name__


def fanout_label(
    base: str, project_root: str | os.PathLike[str], labels: ProjectLabels,
) -> str:
    """Compose a per-project-root fan-out log label, ``'base[project-name]'``.

    **Every fan-out caller parameterized by project_root MUST compose its
    ``log_label`` through this helper.** The contract is not cosmetic — it is
    what makes the transition-only policy above hold at all:

    - the throttle key is ``(log_label, url)``;
    - ONE fused-memory URL serves *every* project_root, so a fixed literal
      label collapses all roots onto a single key;
    - :func:`note_fanout_success` **pops** that key, so a healthy root's
      success in the same UI poll cycle clears a broken root's open streak.
      The broken root's next failure is therefore ``streak == 1`` again,
      re-arming the opening WARNING *and* adding a 'recovered' WARNING —
      every cycle, indefinitely. That is precisely the sustained flood the
      transition-only policy exists to prevent (task 3871), reintroduced
      through the key rather than the level.

    A collapsed key also erases the diagnosis: the message names only the
    shared URL, so the operator cannot tell *which* project_root is down.

    The discriminator is the root's project label in *labels*
    (``dashboard/project_labels.py::ProjectLabels``), unique across the
    configured roots, so same-basename roots keep independent streaks and an
    operator log label is the same string as the project chip the UI renders.
    This docstring is the single place the convention is written down.
    """
    return f'{base}[{labels.of(project_root)}]'


def log_fanout_failure(log_label: str, url: str, exc: BaseException) -> None:
    """Record one per-URL fan-out failure under the transition-only policy.

    WARNING for the first failure of a streak (and every
    ``_FANOUT_REWARN_EVERY``-th thereafter), DEBUG for the repeats.
    :func:`first_success` reports through it, so every fan-out path shares one
    policy.
    """
    step = _failure_streaks.failure((log_label, url))
    detail = describe_exc(exc)
    if step.fired:
        logger.warning('%s failed for %s: %s', log_label, url, detail)
    elif step.count % _FANOUT_REWARN_EVERY == 0:
        logger.warning(
            '%s still failing for %s (%d consecutive): %s',
            log_label, url, step.count, detail,
        )
    else:
        logger.debug(
            '%s failed for %s (%d consecutive): %s', log_label, url, step.count, detail,
        )


def note_fanout_success(log_label: str, url: str) -> None:
    """Close an open failure streak for *(log_label, url)*, logging recovery.

    Emits at WARNING — the same level as the streak's opening line — so the
    incident has a visible closing bracket at the operator's default level.
    Bounded by construction: it fires only when a streak was actually open,
    i.e. at most once per opening WARNING.
    """
    key = (log_label, url)
    streak = _failure_streaks.count(key)
    _failure_streaks.success(key)
    if streak:
        logger.warning(
            '%s recovered for %s after %d consecutive failure(s)',
            log_label, url, streak,
        )


def reset_failure_streaks() -> None:
    """Forget all open failure streaks (test/admin hook).

    A test module that asserts fan-out log output calls this around each test:
    otherwise an earlier test's failure would silently demote a later test's
    first WARNING to DEBUG.
    """
    _failure_streaks.forget(_failure_streaks.tracked_keys)


async def call_with_deadline(
    url: str,
    call: Callable[[str], Awaitable[V]],
    deadline: float | None = None,
) -> V:
    """Await ``call(url)`` under a whole-operation *deadline*, in seconds.

    The shared layering primitive for this cluster: an MCP ``timeout`` is a
    per-HTTP-request budget and cannot bound an operation (see the note beside
    :data:`_DEFAULT_PER_URL_DEADLINE_SECONDS`), so a hard bound has to come
    from an enclosing deadline. This is the one copy the fan-out helpers use.

    ``deadline=None`` means :data:`_DEFAULT_PER_URL_DEADLINE_SECONDS`, resolved
    HERE at *call* time rather than captured as a def-time default argument, so
    a monkeypatched module constant takes effect immediately — the same idiom
    :class:`TTLCache` documents for ``ttl_seconds``. Resolving it in this one
    place keeps the constant private to this module rather than reached into
    across a module boundary.

    On expiry the ``TimeoutError`` ``asyncio.timeout`` raises carries an EMPTY
    message, which :func:`describe_exc` degrades to the content-free string
    ``'TimeoutError'`` — exactly the causeless log line and offline pill that
    function exists to prevent. It is therefore re-raised as a message-bearing
    ``TimeoutError`` naming the budget, so an operator can tell "our
    whole-operation backstop fired" from an httpx read timeout. A plain
    ``TimeoutError`` (not :class:`PreformattedFanoutError`) is used because
    ``describe_exc``'s normal ``'Type: message'`` rendering is already correct
    here — the type name is the diagnosis, not a duplicate prefix.

    Whose deadline fired is decided STRUCTURALLY, by ``asyncio.timeout``'s
    ``expired()``, never by sniffing the exception's message. Only OUR budget's
    expiry is re-rendered; a ``TimeoutError`` raised by *call* itself — most
    importantly one from a nested ``asyncio.wait_for`` with its own, tighter
    budget, which raises an EMPTY message too — is re-raised untouched. Message
    emptiness would have mis-attributed such an expiry as "no response within
    75.0s" after 2s, putting a wrong number in the one operator-facing string
    this helper exists to make trustworthy.
    """
    if deadline is None:
        deadline = _DEFAULT_PER_URL_DEADLINE_SECONDS
    cm = asyncio.timeout(deadline)
    try:
        async with cm:
            return await call(url)
    except TimeoutError:
        if not cm.expired():
            raise
        raise TimeoutError(
            f'no response within {deadline:.1f}s (whole-operation deadline)',
        ) from None


async def first_success(
    urls: Sequence[str],
    call: Callable[[str], Awaitable[V]],
    *,
    log_label: str,
    offline_result: Callable[[list[str]], V],
    log_failures: bool = True,
    per_url_timeout: float | None = None,
    ambiguous_result: Callable[[list[str]], V] | None = None,
) -> V:
    """Call *call(url)* for each URL in order; return the first success.

    ``call`` is invoked with one URL at a time and must return an awaitable
    (a single MCP tool call, or a coroutine performing several paired calls
    against that URL). On any member of
    :data:`FANOUT_FAILURE_EXCEPTIONS` — transport errors, a whole-operation
    ``TimeoutError``, or a caller-raised ``ValueError`` signalling a soft
    failure; see that tuple for what each one means — the failing URL's cached
    MCP session is invalidated, the error is recorded, and the loop continues
    to the next URL, unless ``ambiguous_result`` is given (see below). Any
    other exception type propagates uncaught.

    If every URL fails, returns ``offline_result(errors)`` where *errors*
    is the list of collected ``f'{url}: {e}'`` strings — letting each
    caller reproduce its own existing offline shape (e.g.
    ``{'offline': True, 'error': '; '.join(errors)}``) while preserving the
    per-URL error detail.

    ``ambiguous_result=None`` means every caught failure fails over, which is
    right for reads. A callable is for MUTATING calls: a failure that may have
    reached the server ends the fan-out with ``ambiguous_result(errors)``,
    because every URL reaches the same store and repeating the call on another
    one could apply it twice (DESIGN.md "Curator Tickets & Routing
    Invariant"). Only the members of :data:`_UNDELIVERED_FAILURES` rule
    delivery out and still fail over. The whole-operation deadline counts as
    ambiguous, because the abandoned exchange keeps running
    (``mcp_client.py::_post``).

    **Per-URL failures are surfaced at WARNING on transition only** — see
    :func:`log_fanout_failure`. The fall-through is silent to the caller (a
    total outage just yields the offline sentinel), so logging at DEBUG would
    leave *no* journal trace at all at the dashboard's default WARNING root
    level, and the operator would see an "offline" pill with no recorded cause
    (task 1814's class of bug, which this path had regressed into). Logging
    every repeat at WARNING is the opposite failure — this helper is on ~8 hot
    paths behind a 2s UI poll — so a streak reports once at its start, once at
    its end, and DEBUG in between. The message names the exception *type*, so
    an ``httpx.PoolTimeout`` (this client's own pool is saturated) is
    distinguishable from a genuinely unreachable endpoint.

    ``log_failures=False`` suppresses that reporting for ``app.py``'s
    MCP-write proxy, which already emits its own fully-detailed WARNING at the
    call site: the failure is then reported exactly once, by the caller,
    rather than twice at the same level.

    **A builtin ``TimeoutError`` is exempt from that suppression** and is
    always reported. It cannot be a duplicate of a call-site line, by
    construction: a whole-operation expiry cancels ``call`` mid-flight, so what
    the call site sees is a ``CancelledError`` — a ``BaseException``, outside
    its own ``except FANOUT_FAILURE_EXCEPTIONS`` — and it logs nothing. Suppressing here too would make a hang
    the ONE failure at that site that leaves no journal trace at all,
    which is the task-1814 shape this module's log policy exists to prevent.

    ``per_url_timeout`` is a **whole-operation deadline applied to each URL's
    attempt**, and it is ON BY DEFAULT. ``None`` is forwarded to
    :func:`call_with_deadline`, which resolves it to
    :data:`_DEFAULT_PER_URL_DEADLINE_SECONDS` at *call* time; there is
    deliberately no way to disable it. A backstop with an off switch is a
    footgun — the only caller who would reach for it is one that has not
    thought about hangs, which is exactly the population it protects. Most live
    call sites (``app.py``'s MCP-write proxy, the three ``tasks.py`` sites,
    ``scheduler.py``'s) have no enclosing deadline of their own and are the
    ones that can park forever; a default-on bound closes that for them without
    editing any of them. A caller wanting a different bound passes its own
    float, as ``metrics.py`` does. Expiry is an ordinary per-URL failure: it is logged,
    collected, invalidated and fallen through like any other, except under
    ``ambiguous_result``, where it counts as ambiguous and ends the fan-out.

    **A cancellation invalidates the in-flight URL's session and then
    re-raises.** ``asyncio.CancelledError`` derives from ``BaseException``, so
    the ``except`` tuple above cannot catch it: a caller's enclosing
    ``asyncio.wait_for`` firing mid-attempt used to unwind this function with
    the hung URL's ``McpSession`` still cached, so every subsequent poll reused
    it and hung identically — the incident shape this helper now closes.
    Invalidating is consistent with the policy already in force here (a
    ``httpx.TimeoutException`` invalidates too, and re-initialising a session
    after a failure is cheap and strictly more conservative), and is harmless
    during process shutdown, when the sessions are being torn down anyway.
    Re-raising is mandatory: swallowing a ``CancelledError`` would break
    shutdown and ``asyncio.gather`` sibling cancellation, which ``app.py``'s
    ``safe_gather_result`` deliberately lets propagate.
    """
    errors: list[str] = []
    for url in urls:
        try:
            # per_url_timeout is forwarded as-is: None means "the module
            # default", which call_with_deadline resolves at call time.
            result = await call_with_deadline(url, call, per_url_timeout)
        except asyncio.CancelledError:
            # Deliberately NOT reported through log_fanout_failure: a
            # cancellation is not an endpoint failure, and counting it would
            # corrupt the streak counters that gate the transition-only
            # WARNING policy above (a cancelled poll would open a streak that
            # demotes the next real failure's opening WARNING to DEBUG).
            mcp_client.invalidate_session(url)
            raise
        except FANOUT_FAILURE_EXCEPTIONS as e:
            # A whole-operation expiry is reported even when the caller asked
            # for silence — see the log_failures paragraph above for why it
            # can never be a duplicate of the call site's own line.
            if log_failures or isinstance(e, TimeoutError):
                log_fanout_failure(log_label, url, e)
            errors.append(f'{url}: {describe_exc(e)}')
            mcp_client.invalidate_session(url)
            if ambiguous_result is not None and not _delivery_ruled_out(e):
                return ambiguous_result(errors)
        else:
            # Unconditional, unlike the failure report: a timeout can open a
            # streak even at a log_failures=False site, and a streak left open
            # would silently demote that site's NEXT opening WARNING to DEBUG.
            # This stays silent for those callers as before whenever no streak
            # is open — note_fanout_success is then a no-op.
            note_fanout_success(log_label, url)
            return result
    return offline_result(errors)
