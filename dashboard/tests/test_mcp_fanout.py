"""Tests for dashboard.data.mcp_fanout — the shared first_success fan-out helper.

first_success() lifts the canonical "try each configured URL in order, return
the first success, invalidate the session and fall through on failure" pattern
out of dashboard.data.memory._first_success into one reusable helper. These tests cover all of its
genuinely-new (not previously tested anywhere) behaviour: failover order,
per-exception-type fall-through with session invalidation, the all-fail
sentinel, the success/no-invalidation path, and uncaught-exception
propagation.
"""

from __future__ import annotations

import asyncio
import logging

import httpx
import pytest
from _dashboard_helpers import record_invalidations
from shared.mcp_session import McpFailureKind

from dashboard.data import mcp_client, mcp_fanout
from dashboard.data.mcp_fanout import (
    FanoutFailureKind,
    classify_fanout_failure,
    describe_exc,
    first_success,
    log_fanout_failure,
    note_fanout_success,
)
from dashboard.project_labels import ProjectLabels

pytestmark = pytest.mark.medium


def _offline_result(errors: list[str]) -> dict:
    """Canonical offline sentinel shape shared by memory.py and tasks.py."""
    return {'offline': True, 'error': '; '.join(errors)}


def _http_status_error(url: str = 'http://x') -> httpx.HTTPStatusError:
    """Build a real httpx.HTTPStatusError (request/response are required kwargs)."""
    request = httpx.Request('POST', f'{url}/mcp')
    response = httpx.Response(500, request=request)
    return httpx.HTTPStatusError('Server Error', request=request, response=response)


def _hanging_call(hang_url: str, attempted: list[str]):
    """Build a *call* recording every url it is handed, parking on *hang_url*.

    The never-set ``asyncio.Event`` models a server that accepted the request
    and then went silent — the shape a per-HTTP-request budget cannot bound
    (see the derivation beside
    ``mcp_fanout._DEFAULT_PER_URL_DEADLINE_SECONDS``). One definition, shared
    by the deadline class and the cancellation class below, so the two exits
    they pin are exercised against the same notion of "hung".
    """
    never = asyncio.Event()

    async def call(url):
        attempted.append(url)
        if url == hang_url:
            await never.wait()
        return 'ok'

    return call


def _assert_next_failure_opens_a_streak(caplog, log_label: str, url: str, why: str) -> None:
    """The next real failure for *(log_label, url)* logs its opening WARNING, not a repeat."""
    caplog.clear()
    with caplog.at_level(logging.DEBUG, logger='dashboard.data.mcp_fanout'):
        log_fanout_failure(log_label, url, RuntimeError('real failure'))
    (record,) = [r for r in caplog.records if r.name == 'dashboard.data.mcp_fanout']
    assert record.levelno == logging.WARNING, why
    assert record.getMessage().startswith(f'{log_label} failed for {url}: '), why


@pytest.fixture(autouse=True)
def _clean_streaks():
    """Reset the fan-out failure streaks before and after each test."""
    mcp_fanout.reset_failure_streaks()
    yield
    mcp_fanout.reset_failure_streaks()


@pytest.fixture
def invalidated(monkeypatch) -> list[str]:
    """Every url first_success evicts, recorded by a spy on ``mcp_client.invalidate_session``."""
    return record_invalidations(monkeypatch, mcp_client)


# ── (a) failover order + short-circuit ──────────────────────────────


class TestFirstSuccessFailoverOrder:
    """First failing URL is attempted, second (succeeding) URL short-circuits."""

    async def test_first_fails_second_succeeds_third_never_attempted(self):
        attempted: list[str] = []
        urls = ['http://a', 'http://b', 'http://c']

        async def call(url):
            attempted.append(url)
            if url == 'http://a':
                raise httpx.ConnectError('refused')
            return f'{url}-payload'

        result = await first_success(
            urls, call, log_label='test', offline_result=_offline_result,
        )

        assert result == 'http://b-payload'
        assert attempted == ['http://a', 'http://b'], (
            f'expected A then B only (C never attempted), got {attempted}'
        )


# ── (b) per-exception failover + session invalidation ───────────────


class TestFirstSuccessPerExceptionFailover:
    """Each caught exception type falls through AND invalidates the failing session."""

    @pytest.mark.parametrize(
        'exc',
        [
            httpx.ConnectError('refused'),
            httpx.TimeoutException('timed out'),
            _http_status_error(),
            ValueError('bad result'),
            httpx.ReadError('reset'),
            httpx.WriteError('broken pipe'),
            httpx.RemoteProtocolError('server disconnected without sending a response'),
            ConnectionResetError('reset by peer'),
        ],
        ids=[
            'ConnectError', 'TimeoutException', 'HTTPStatusError', 'ValueError',
            'ReadError', 'WriteError', 'RemoteProtocolError', 'ConnectionResetError',
        ],
    )
    async def test_falls_through_and_invalidates_failing_session(self, exc, invalidated):
        async def call(url):
            if url == 'http://x':
                raise exc
            return 'ok'

        result = await first_success(
            ['http://x', 'http://y'], call,
            log_label='test', offline_result=_offline_result,
        )

        assert result == 'ok'
        assert invalidated == ['http://x'], (
            "first_success must invalidate the failing url's session"
        )



# ── (b1) one classification of a fan-out failure ───────────────────


def _preformatted_from(cause: BaseException | None) -> mcp_fanout.PreformattedFanoutError:
    """A PreformattedFanoutError raised ``from`` *cause*, as call sites raise it."""
    try:
        if cause is None:
            raise mcp_fanout.PreformattedFanoutError('ConnectError: refused (project_root=/r)')
        raise mcp_fanout.PreformattedFanoutError(describe_exc(cause)) from cause
    except mcp_fanout.PreformattedFanoutError as wrapped:
        return wrapped


def _member_instance(member: type[Exception]) -> Exception:
    """An instance of *member*, one of FANOUT_FAILURE_EXCEPTIONS' types."""
    if issubclass(member, httpx.HTTPStatusError):
        return _http_status_error()
    return member('x')


class TestClassifyFanoutFailure:
    """classify_fanout_failure names the kind of any fan-out failure, deadline first."""

    @pytest.mark.parametrize(
        ('exc', 'kind'),
        [
            (TimeoutError('x'), FanoutFailureKind.DEADLINE),
            (httpx.ReadTimeout('x'), FanoutFailureKind.DEADLINE),
            (httpx.ConnectTimeout('x'), FanoutFailureKind.DEADLINE),
            (httpx.PoolTimeout('x'), FanoutFailureKind.DEADLINE),
            (httpx.ConnectError('x'), FanoutFailureKind.UNREACHABLE),
            (httpx.ReadError('x'), FanoutFailureKind.UNREACHABLE),
            (httpx.RemoteProtocolError('x'), FanoutFailureKind.UNREACHABLE),
            (_http_status_error(), FanoutFailureKind.UNREACHABLE),
            (ConnectionRefusedError('x'), FanoutFailureKind.UNREACHABLE),
            (OSError('x'), FanoutFailureKind.UNREACHABLE),
            (ValueError('x'), FanoutFailureKind.BAD_REPLY),
            (
                mcp_client.McpReplyError(McpFailureKind.TOOL_ERROR, 'x'),
                FanoutFailureKind.BAD_REPLY,
            ),
        ],
        ids=[
            'TimeoutError', 'ReadTimeout', 'ConnectTimeout', 'PoolTimeout',
            'ConnectError', 'ReadError', 'RemoteProtocolError', 'HTTPStatusError',
            'ConnectionRefusedError', 'OSError', 'ValueError', 'McpReplyError',
        ],
    )
    def test_kind_of_each_failure(self, exc, kind):
        assert classify_fanout_failure(exc) is kind

    @pytest.mark.parametrize(
        ('cause', 'kind'),
        [
            (httpx.ConnectError('refused'), FanoutFailureKind.UNREACHABLE),
            (TimeoutError(), FanoutFailureKind.DEADLINE),
            (None, FanoutFailureKind.BAD_REPLY),
            (KeyError('boom'), FanoutFailureKind.BAD_REPLY),
        ],
        ids=['from-ConnectError', 'from-TimeoutError', 'no-cause', 'from-non-member'],
    )
    def test_a_preformatted_failure_is_classified_by_its_cause(self, cause, kind):
        assert classify_fanout_failure(_preformatted_from(cause)) is kind

    @pytest.mark.parametrize(
        'member', mcp_fanout.FANOUT_FAILURE_EXCEPTIONS,
        ids=lambda member: member.__name__,
    )
    def test_every_member_of_the_tuple_classifies(self, member):
        assert isinstance(classify_fanout_failure(_member_instance(member)), FanoutFailureKind)

    def test_a_non_member_is_refused_by_name(self):
        with pytest.raises(TypeError, match='KeyError'):
            classify_fanout_failure(KeyError('boom'))

    def test_wire_values(self):
        assert {kind.value for kind in FanoutFailureKind} == {
            'deadline', 'unreachable', 'bad_reply',
        }


# ── (b2) a builtin TimeoutError is a per-URL failure, not a propagating error ─


class TestFirstSuccessTimeoutIsAFailure:
    """A bare builtin ``TimeoutError`` from *call* falls through like any failure.

    ``httpx.TimeoutException`` is NOT a subclass of the builtin
    ``TimeoutError`` — they share only ``Exception`` — so a ``call`` closure
    raising the builtin (the type ``asyncio.wait_for`` raises on expiry)
    escaped first_success's catch tuple entirely and propagated to the caller,
    skipping the WARNING, the collected error string and the session teardown.
    Catching it directly closes that gap for every call site.
    """

    async def test_timeout_error_falls_through_and_invalidates(self, caplog, invalidated):
        async def call(url):
            if url == 'http://x':
                raise TimeoutError('slow')
            return 'ok'

        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            result = await first_success(
                ['http://x', 'http://y'], call,
                log_label='test', offline_result=_offline_result,
            )

        assert result == 'ok', 'a timed-out url must fall through to the next one'
        assert invalidated == ['http://x'], (
            "a builtin TimeoutError must invalidate the failing url's session"
        )
        warnings = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == 1, (
            f'expected exactly one WARNING for the timed-out url, got {warnings}'
        )
        assert 'http://x' in warnings[0] and 'TimeoutError' in warnings[0], (
            f'the warning must name the url and the exception type, got {warnings[0]}'
        )
        assert 'slow' in warnings[0], (
            "call's OWN message must survive: call_with_deadline re-renders "
            'only ITS budget\'s expiry (decided by asyncio.timeout.expired(), '
            'not by message emptiness), so a caller-raised TimeoutError is '
            'never overwritten with the generic whole-operation string — '
            f'got {warnings[0]}'
        )

    async def test_all_urls_timing_out_returns_the_offline_sentinel(self):
        urls = ['http://a', 'http://b']

        async def call(url):
            raise TimeoutError(f'{url} slow')

        result = await first_success(
            urls, call, log_label='test', offline_result=_offline_result,
        )

        assert result['offline'] is True
        assert 'http://a' in result['error']
        assert 'http://b' in result['error']
        assert 'TimeoutError' in result['error'], (
            f'the operator must be told the cause was a timeout, got {result["error"]}'
        )
        assert 'http://a slow' in result['error'], (
            "each url's OWN diagnosis must reach the operator verbatim, not be "
            'replaced by the whole-operation budget string, got '
            f'{result["error"]}'
        )

# ── (b3) a HANGING url is bounded by first_success's own deadline ────


class TestFirstSuccessWholeOperationDeadline:
    """A url that never returns must not park the whole fan-out forever.

    ``mcp_tool_call``'s ``timeout`` is a PER-HTTP-REQUEST budget, so it cannot
    bound the operation: a cold session performs three posts, and httpx's
    ``read`` timeout bounds each individual socket read rather than the whole
    body (see the derivation next to
    ``mcp_fanout._DEFAULT_PER_URL_DEADLINE_SECONDS``). first_success therefore
    carries its own default-on whole-operation deadline per url, after which
    the hung url is logged, invalidated and fallen through like any other
    failure.

    Every test here wraps the call in an OUTER ``asyncio.wait_for(..., 5)``.
    That guard is mandatory, not decorative: without it a regression that
    restores the unbounded await is SIGALRM-killed at the suite's 60s
    pytest-timeout with no traceback, instead of failing fast and legibly.
    """

    async def test_hung_url_is_bounded_invalidated_and_fallen_through(self, invalidated):
        attempted: list[str] = []
        result = await asyncio.wait_for(
            first_success(
                ['http://a', 'http://b'],
                _hanging_call('http://a', attempted),
                log_label='test',
                offline_result=_offline_result,
                per_url_timeout=0.05,
            ),
            timeout=5,
        )

        assert result == 'ok', 'the hung url must fall through to the next one'
        assert attempted == ['http://a', 'http://b'], (
            f'B must still be attempted after A is cut off, got {attempted}'
        )
        assert invalidated == ['http://a'], (
            "a hung url's wedged session must be invalidated, not left cached"
        )

    async def test_collected_error_names_the_deadline_that_fired(self):
        attempted: list[str] = []
        never = asyncio.Event()

        async def call(url):
            attempted.append(url)
            await never.wait()
            # Unreachable: the Event is never set, so this leg only ever ends
            # by the deadline firing. Present so the closure's inferred return
            # type is NoReturn and V solves from offline_result, matching
            # TestFirstSuccessAllFail's raising `call` above — which is also
            # why this one test does not use the module-level _hanging_call:
            # that helper hangs on ONE url and returns 'ok' for the rest, so it
            # can neither fail EVERY url nor keep V unbound from `str`.
            raise AssertionError('unreachable')  # pragma: no cover

        result = await asyncio.wait_for(
            first_success(
                ['http://a', 'http://b'], call,
                log_label='test',
                offline_result=_offline_result,
                per_url_timeout=0.1,
            ),
            timeout=5,
        )

        assert result['offline'] is True
        assert 'TimeoutError' in result['error'], (
            f'the sentinel must name the exception type, got {result["error"]}'
        )
        assert '0.1' in result['error'], (
            'the sentinel must name the budget that fired so an operator can '
            'tell our whole-operation backstop from an httpx read timeout, '
            f'got {result["error"]}'
        )

    async def test_default_deadline_applies_with_no_argument_at_call_time(
        self, monkeypatch, invalidated,
    ):
        """The default is read INSIDE first_success, not bound at def time.

        Pins the ``TTLCache.ttl_seconds`` idiom: a monkeypatched module
        constant must take effect immediately, which is the only thing that
        makes the default path testable without a real 45s wait.
        """
        monkeypatch.setattr(mcp_fanout, '_DEFAULT_PER_URL_DEADLINE_SECONDS', 0.05)

        attempted: list[str] = []
        result = await asyncio.wait_for(
            first_success(
                ['http://a', 'http://b'],
                _hanging_call('http://a', attempted),
                log_label='test',
                offline_result=_offline_result,
            ),
            timeout=5,
        )

        assert result == 'ok'
        assert attempted == ['http://a', 'http://b']
        assert invalidated == ['http://a']

# ── (b4) a CALLER-imposed cancellation must still invalidate ─────────


class TestFirstSuccessInvalidatesOnCancellation:
    """A cancellation mid-``call`` must not leave the wedged session cached.

    ``asyncio.CancelledError`` derives from ``BaseException``, so it bypasses
    first_success's ``except`` tuple entirely: a caller's enclosing
    ``asyncio.wait_for`` firing mid-attempt used to unwind first_success with
    the hung url's ``McpSession`` still cached, so the next
    poll cycle reused it and hung identically. That is the incident shape this
    class pins — for the call-site class that DOES carry its own deadline.

    The cancellation must still PROPAGATE, never be swallowed into a
    fall-through: shutdown and ``asyncio.gather`` sibling-cancellation depend
    on it, which is why each test asserts the next url was never attempted.
    """

    async def test_caller_wait_for_cancels_and_session_is_invalidated(self, caplog, invalidated):
        attempted: list[str] = []
        # per_url_timeout is deliberately LARGE so the OUTER wait_for is the
        # one that fires, isolating the cancellation path from the
        # deadline path exercised by TestFirstSuccessWholeOperationDeadline.
        with (
            caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'),
            pytest.raises(TimeoutError),
        ):
            await asyncio.wait_for(
                first_success(
                    ['http://a', 'http://b'],
                    _hanging_call('http://a', attempted),
                    log_label='test',
                    offline_result=_offline_result,
                    per_url_timeout=30.0,
                ),
                timeout=0.05,
            )

        # The handler's other half, and the one a refactor is most likely to
        # undo: a cancellation must NOT be reported through log_fanout_failure.
        # Doing so would open a streak for (test, http://a), and the next REAL
        # failure there would then be its second — demoting that failure's
        # opening WARNING to DEBUG under the transition-only policy, silently,
        # for every subsequent poll. Without these two assertions, moving
        # log_fanout_failure into the CancelledError branch passes the suite.
        assert not [
            r for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ], 'a cancellation is not an endpoint failure and must not be reported'
        assert invalidated == ['http://a'], (
            'a cancelled in-flight url must have its wedged session '
            'invalidated, or every subsequent poll reuses it and hangs'
        )
        assert attempted == ['http://a'], (
            'the cancellation must propagate, not be swallowed into a '
            f'fall-through to the next url, got {attempted}'
        )
        _assert_next_failure_opens_a_streak(
            caplog, 'test', 'http://a',
            'a cancellation must leave no streak behind, or it demotes the '
            "next real failure's opening WARNING to DEBUG",
        )

    async def test_direct_task_cancel_propagates_and_invalidates(self, caplog, invalidated):
        attempted: list[str] = []

        task = asyncio.create_task(
            first_success(
                ['http://a', 'http://b'],
                _hanging_call('http://a', attempted),
                log_label='test',
                offline_result=_offline_result,
                per_url_timeout=30.0,
            ),
        )
        # Yield until the hung leg is actually in flight before cancelling.
        while not attempted:
            await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert invalidated == ['http://a']
        assert attempted == ['http://a']
        _assert_next_failure_opens_a_streak(
            caplog, 'test', 'http://a',
            'a task.cancel() is not an endpoint failure either — see the '
            'streak reasoning in the test above',
        )

# ── (c) all-fail → offline_result(errors) ────────────────────────────


class TestFirstSuccessAllFail:
    """When every URL fails, returns offline_result(errors) with per-URL detail."""

    async def test_all_fail_returns_offline_result_with_per_url_errors(self):
        urls = ['http://a', 'http://b']

        async def call(url):
            raise httpx.ConnectError(f'{url} refused')

        result = await first_success(
            urls, call, log_label='test', offline_result=_offline_result,
        )

        assert result['offline'] is True
        assert 'http://a' in result['error']
        assert 'http://b' in result['error']
        assert 'refused' in result['error']


# ── (c2) per-URL failures are surfaced at WARNING, on transition ─────


class TestFirstSuccessLogsFailuresAtWarning:
    """A failing URL must leave a journal trace at WARNING, not DEBUG.

    The dashboard runs at the default WARNING root level, so a DEBUG log
    here means a *total* fused-memory/escalation outage produces no journal
    record at all — the fan-out silently degrades to the offline sentinel
    and the operator sees only an "offline" pill with no cause. Same class
    of fix as task 1814.

    The opposite failure is equally real: first_success is on ~8 hot paths
    behind a 2s UI poll, so WARNING-per-failure would turn a *sustained*
    outage into hundreds of identical lines a minute. The policy is therefore
    transition-only — see TestFanoutFailureThrottling below.
    """

    async def test_each_failing_url_logs_one_warning(self, caplog):
        urls = ['http://a', 'http://b']

        async def call(url):
            raise httpx.ConnectError(f'{url} refused')

        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            result = await first_success(
                urls, call, log_label='get_memory_status',
                offline_result=_offline_result,
            )

        assert result['offline'] is True, 'still returns the caller offline sentinel'

        warnings = [
            r for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == len(urls), (
            f'expected one WARNING per failing URL, got {len(warnings)}: '
            f'{[r.getMessage() for r in warnings]}'
        )
        messages = [r.getMessage() for r in warnings]
        for url, message in zip(urls, messages, strict=True):
            assert 'get_memory_status' in message, (
                f'warning must name the log_label, got: {message}'
            )
            assert url in message, f'warning must name the failing url, got: {message}'
            assert 'refused' in message, (
                f'warning must carry the underlying error, got: {message}'
            )


# ── (c3) sustained failure must not become a log flood ───────────────


class TestFanoutFailureThrottling:
    """WARNING on transition; DEBUG for the repeats in between.

    A total fused-memory outage lasts minutes-to-hours while the UI polls
    every 2s across ~8 fan-out paths. One WARNING per failure would emit
    order 150-300 lines/minute indefinitely, burying the first (diagnostic)
    line and growing the journal without bound. The operator is served by the
    first occurrence and by the recovery line, not by the 10,000th repeat.
    """

    @staticmethod
    async def _fail_once(label: str = 'probe', url: str = 'http://a') -> None:
        async def call(_url):
            raise httpx.ConnectError('refused')

        await first_success(
            [url], call, log_label=label, offline_result=_offline_result,
        )

    async def _succeed_once(self, label: str = 'probe', url: str = 'http://a'):
        async def call(_url):
            return 'ok'

        return await first_success(
            [url], call, log_label=label, offline_result=_offline_result,
        )

    async def test_repeat_failures_are_demoted_to_debug(self, caplog):
        with caplog.at_level(logging.DEBUG, logger='dashboard.data.mcp_fanout'):
            for _ in range(5):
                await self._fail_once()

        records = [r for r in caplog.records if r.name == 'dashboard.data.mcp_fanout']
        warnings = [r for r in records if r.levelno == logging.WARNING]
        debugs = [r for r in records if r.levelno == logging.DEBUG]

        assert len(warnings) == 1, (
            f'a sustained streak must warn exactly once, got '
            f'{[r.getMessage() for r in warnings]}'
        )
        assert len(debugs) == 4, (
            f'the 4 repeats must still be recorded at DEBUG, got '
            f'{[r.getMessage() for r in debugs]}'
        )

    async def test_streaks_are_tracked_per_label_and_url(self, caplog):
        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            await self._fail_once(label='probe', url='http://a')
            await self._fail_once(label='probe', url='http://b')
            await self._fail_once(label='other', url='http://a')

        warnings = [
            r for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == 3, (
            'each (log_label, url) pair reports independently, got '
            f'{[r.getMessage() for r in warnings]}'
        )

    async def test_recovery_closes_the_streak_and_re_arms_the_warning(self, caplog):
        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            await self._fail_once()
            await self._fail_once()  # demoted to DEBUG
            assert await self._succeed_once() == 'ok'
            await self._fail_once()  # streak closed → warns again

        messages = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(messages) == 3, (
            f'expected open + recovery + re-open, got {messages}'
        )
        assert 'recovered' in messages[1], (
            f'the streak needs a visible closing bracket, got {messages[1]}'
        )
        assert '2 consecutive' in messages[1], (
            f'recovery should report the streak length, got {messages[1]}'
        )

    def test_success_after_n_failures_logs_one_recovery_line_naming_n(self, caplog):
        with caplog.at_level(logging.DEBUG, logger='dashboard.data.mcp_fanout'):
            for _ in range(3):
                log_fanout_failure('probe', 'http://a', RuntimeError('down'))
            caplog.clear()
            note_fanout_success('probe', 'http://a')
            note_fanout_success('probe', 'http://a')

        messages = [
            r.getMessage() for r in caplog.records if r.name == 'dashboard.data.mcp_fanout'
        ]
        assert messages == ['probe recovered for http://a after 3 consecutive failure(s)'], (
            f'one closing bracket per streak, naming its length, got {messages}'
        )

    async def test_reset_failure_streaks_clears_streak_state(self, caplog):
        await self._fail_once()
        mcp_fanout.reset_failure_streaks()
        caplog.clear()  # drop the opening WARNING captured above

        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            await self._fail_once()

        warnings = [
            r for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == 1, (
            'reset_failure_streaks must clear throttling state so one test cannot '
            "silently demote the next test's first WARNING to DEBUG"
        )

    async def test_log_failures_false_suppresses_the_fanout_report(self, caplog):
        """app.py's MCP-write proxy logs its own detailed WARNING at the call site."""
        async def call(_url):
            raise httpx.ConnectError('refused')

        with caplog.at_level(logging.DEBUG, logger='dashboard.data.mcp_fanout'):
            result = await first_success(
                ['http://a'], call, log_label='cancel_ticket',
                offline_result=_offline_result, log_failures=False,
            )

        assert result['offline'] is True, 'still returns the caller offline sentinel'
        assert not [
            r for r in caplog.records if r.name == 'dashboard.data.mcp_fanout'
        ], 'log_failures=False must leave reporting entirely to the caller'


# ── (c4) an empty-str exception must still name a cause ──────────────


class TestFanoutFailureNamesTheExceptionType:
    """``httpx.PoolTimeout`` stringifies to '' — the type name is the signal.

    A PoolTimeout means *this client's own* connection pool is saturated, not
    that the server is down; with a bare ``str(exc)`` both the WARNING and the
    offline sentinel would read "failed for <url>: " and name nothing. The
    distinction matters now that the shared client carries an explicit
    ``limits=`` bound (task 3871, app.py).
    """

    async def test_pool_timeout_is_named_in_the_warning_and_the_sentinel(self, caplog):
        async def call(_url):
            # An empty message is exactly how httpx raises this in practice.
            raise httpx.PoolTimeout('')

        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            result = await first_success(
                ['http://a'], call, log_label='get_status',
                offline_result=_offline_result,
            )

        warnings = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == 1
        assert 'PoolTimeout' in warnings[0], (
            f'pool saturation must be distinguishable from a dead endpoint, '
            f'got: {warnings[0]}'
        )
        assert 'PoolTimeout' in result['error'], (
            f'the offline sentinel must name a cause too, got: {result["error"]}'
        )


# ── (c4b) an already-rendered cause must not be prefixed twice ───────


class TestPreformattedFanoutError:
    """A call site that already rendered 'Type: message' must not be re-prefixed.

    ``first_success`` renders every caught exception through ``describe_exc``,
    which unconditionally prepends ``type(exc).__name__``. A call site that has
    already formatted the *real* cause and re-raises it therefore reached the
    operator doubled — ``'ValueError: ConnectError: refused'`` in the
    cancel_ticket 502 detail and in the dashboard's offline pill.
    """

    def test_is_a_value_error_subclass(self):
        from dashboard.data.mcp_fanout import PreformattedFanoutError

        assert issubclass(PreformattedFanoutError, ValueError), (
            "first_success's catch tuple and callers' own `except ValueError` "
            'must keep working unchanged'
        )

    def test_describe_exc_returns_the_message_verbatim(self):
        from dashboard.data.mcp_fanout import PreformattedFanoutError, describe_exc

        exc = PreformattedFanoutError('ConnectError: refused')
        assert describe_exc(exc) == 'ConnectError: refused', (
            'an already-rendered cause must not gain a second type prefix'
        )

    def test_a_plain_value_error_is_still_prefixed(self):
        from dashboard.data.mcp_fanout import describe_exc

        assert describe_exc(ValueError('ConnectError: refused')) == (
            'ValueError: ConnectError: refused'
        ), 'the opt-out is the marker type only — plain ValueError is unchanged'

    def test_an_empty_message_still_names_a_type(self):
        from dashboard.data.mcp_fanout import PreformattedFanoutError, describe_exc

        # The content-free-log-line wart describe_exc exists to prevent
        # (httpx.PoolTimeout stringifies to '') must not re-enter here.
        assert describe_exc(PreformattedFanoutError('')) == 'PreformattedFanoutError'

    async def test_first_success_emits_a_single_prefix_end_to_end(self, caplog):
        from dashboard.data.mcp_fanout import PreformattedFanoutError

        async def call(_url):
            raise PreformattedFanoutError('ConnectError: refused')

        with caplog.at_level(logging.WARNING, logger='dashboard.data.mcp_fanout'):
            result = await first_success(
                ['http://a'], call, log_label='cancel_ticket',
                offline_result=_offline_result,
            )

        assert result['error'] == 'http://a: ConnectError: refused', (
            f'the offline sentinel must carry one prefix, got {result["error"]!r}'
        )
        assert 'ValueError: ConnectError' not in result['error']

        warnings = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
        ]
        assert len(warnings) == 1
        assert 'ValueError: ConnectError' not in warnings[0], (
            f'the WARNING must not double the prefix either, got {warnings[0]}'
        )


# ── (c5) per-project-root label discrimination ───────────────────────


_BASENAME_LABELS = ProjectLabels.of_roots(())
_TEAM_A = '/srv/team-a/app'
_TEAM_B = '/srv/team-b/app'
_TEAM_LABELS = ProjectLabels.of_roots([_TEAM_A, _TEAM_B])


class TestFanoutLabel:
    """``fanout_label`` composes the throttle key's per-project-root discriminator.

    The streak key is ``(log_label, url)``, and ONE fused-memory URL serves
    every project_root — so a fan-out caller parameterized by project_root that
    passes a fixed literal label collapses every root onto one key. Because
    ``note_fanout_success`` *pops* that key, a healthy root's success in the
    same poll cycle clears a broken root's open streak, re-arming the opening
    WARNING (plus a 'recovered' WARNING) every cycle — the exact sustained
    flood the transition-only policy exists to prevent.
    """

    def test_composes_base_and_project_basename(self):
        from dashboard.data.mcp_fanout import fanout_label

        assert fanout_label('fetch_tasks', '/home/leo/src/dark-factory', _BASENAME_LABELS) == (
            'fetch_tasks[dark-factory]'
        ), 'must generalize scheduler.py\'s existing base[label] shape'

    def test_trailing_slash_is_stripped(self):
        from dashboard.data.mcp_fanout import fanout_label

        assert fanout_label('fetch_tasks', '/a/b/', _BASENAME_LABELS) == 'fetch_tasks[b]', (
            'a configured root with a trailing slash must not yield an empty label'
        )

    def test_pathlib_path_yields_the_same_label_as_the_equivalent_str(self):
        from pathlib import Path

        from dashboard.data.mcp_fanout import fanout_label

        # Callers pass both: metrics passes a Path-derived str, scheduler a Path.
        assert fanout_label('list_tickets', Path('/a/b'), _BASENAME_LABELS) == fanout_label(
            'list_tickets', '/a/b', _BASENAME_LABELS,
        ) == 'list_tickets[b]'

    def test_root_without_a_basename_falls_back_to_the_full_string(self):
        from dashboard.data.mcp_fanout import fanout_label

        assert fanout_label('fetch_tasks', '/', _BASENAME_LABELS) == 'fetch_tasks[/]', (
            'a basename-less root must not degrade to a content-free "[]"'
        )

    def test_distinct_roots_produce_distinct_labels(self):
        from dashboard.data.mcp_fanout import fanout_label

        # This is the property the throttle key actually depends on.
        assert fanout_label('fetch_tasks', '/srv/proj-a', _BASENAME_LABELS) != fanout_label(
            'fetch_tasks', '/srv/proj-b', _BASENAME_LABELS,
        )

    def test_label_is_composed_from_the_single_project_label_definition(self):
        """``fanout_label`` must delegate to ``ProjectLabels``, not re-derive the rule.

        ``ProjectLabels`` is the one definition every dashboard module labels
        projects with; a future edit that inlines a rule here again would
        silently re-fork it.
        """
        from pathlib import Path

        from dashboard.data.mcp_fanout import fanout_label

        configured = (_TEAM_A, Path(_TEAM_B))
        unconfigured = ('/home/leo/src/dark-factory', '/a/b/', '/', Path('/srv/proj-a'))
        for root in (*configured, *unconfigured):
            assert fanout_label('fetch_tasks', root, _TEAM_LABELS) == (
                f'fetch_tasks[{_TEAM_LABELS.of(root)}]'
            )

    def test_same_basename_roots_get_distinct_labels(self):
        from dashboard.data.mcp_fanout import fanout_label

        team_a = fanout_label('fetch_tasks', _TEAM_A, _TEAM_LABELS)

        assert team_a == 'fetch_tasks[team-a/app]'
        assert team_a != fanout_label('fetch_tasks', _TEAM_B, _TEAM_LABELS)

    async def test_distinct_roots_keep_independent_streaks_on_one_url(self, caplog):
        """End-to-end: the discriminated labels really do decouple the streaks."""
        warnings = await _streak_warnings(
            caplog, failing_root='/srv/proj-a', healthy_root='/srv/proj-b', labels=_BASENAME_LABELS,
        )

        assert len(warnings) == 1, (
            f"root B's success must not pop root A's streak, got {warnings}"
        )
        assert 'proj-a' in warnings[0], (
            f'the operator must be able to tell which root is down, got {warnings[0]}'
        )

    async def test_same_basename_roots_keep_independent_streaks_on_one_url(self, caplog):
        """Same-basename roots are told apart by their unique labels, not collapsed."""
        warnings = await _streak_warnings(
            caplog, failing_root=_TEAM_A, healthy_root=_TEAM_B, labels=_TEAM_LABELS,
        )

        assert len(warnings) == 1, (
            f"team-b's success must not pop team-a's streak, got {warnings}"
        )
        assert 'team-a/app' in warnings[0], (
            f'the operator must be able to tell which root is down, got {warnings[0]}'
        )


async def _streak_warnings(
    caplog, *, failing_root: str, healthy_root: str, labels: ProjectLabels,
) -> list[str]:
    """Three poll cycles of one failing and one healthy root on ONE shared URL."""
    from dashboard.data.mcp_fanout import fanout_label

    url = 'http://shared-fused-memory:8765'

    async def failing(_url):
        raise httpx.ConnectError('refused')

    async def healthy(_url):
        return 'ok'

    with caplog.at_level(logging.DEBUG, logger='dashboard.data.mcp_fanout'):
        for _ in range(3):
            await first_success(
                [url], failing,
                log_label=fanout_label('fetch_tasks', failing_root, labels),
                offline_result=_offline_result,
            )
            await first_success(
                [url], healthy,
                log_label=fanout_label('fetch_tasks', healthy_root, labels),
                offline_result=_offline_result,
            )

    return [
        r.getMessage() for r in caplog.records
        if r.levelno == logging.WARNING and r.name == 'dashboard.data.mcp_fanout'
    ]


# ── (d) success path: no invalidation, exactly one call ──────────────


class TestFirstSuccessSuccessPath:
    """A first-try success must not invalidate any session and calls exactly once."""

    async def test_success_does_not_invalidate_and_calls_once(self, invalidated):
        call_count = 0

        async def call(url):
            nonlocal call_count
            call_count += 1
            return 'payload'

        result = await first_success(
            ['http://a', 'http://b'], call,
            log_label='test', offline_result=_offline_result,
        )

        assert result == 'payload'
        assert call_count == 1
        assert invalidated == [], 'success path must not invalidate any session'


# ── (e) uncaught exception types propagate ────────────────────────────


class TestFirstSuccessUncaughtException:
    """An exception type outside the caught set must propagate, not be swallowed."""

    async def test_uncaught_exception_type_propagates(self):
        async def call(url):
            raise KeyError('boom')

        with pytest.raises(KeyError):
            await first_success(
                ['http://a'], call, log_label='test', offline_result=_offline_result,
            )
