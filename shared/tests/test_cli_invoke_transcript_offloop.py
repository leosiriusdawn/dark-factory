"""Transcript reads inside ``run_cli_subprocess`` must never run on the event loop (task 3925).

THE INVARIANT UNDER TEST
────────────────────────
Every on-disk transcript read reachable from ``run_cli_subprocess`` —
``count_transcript_turns`` in the startup-regime poll and in the working-regime
progress-extension poll, ``startup_complete_for_session`` at the startup-kill
site, plus ``read_transcript_records`` in the post-kill ``except TimeoutError:``
re-read and on the normal-exit path — must execute on a worker thread
(``asyncio.to_thread``), NOT on the thread running the event loop.

WHY IT MATTERS.  The orchestrator runs every role of every concurrent task on
ONE event loop (``orchestrator/src/orchestrator/cli.py``, ``asyncio.run(_main())``).
Each of these reads globs ``<config_dir>/projects/*/<session_id>.jsonl``, opens
the whole file and ``json.loads`` every line — a 1.0-1.3 MB JSONL for a mature
agent session.  Executed inline on the loop by up to ``max_concurrent_tasks``
agents, that blocking work starves every other coroutine in the process.  The
sibling rationale is stated at ``run_substrate_recheck`` in
``orchestrator/src/orchestrator/harness.py``, and the invariant itself is stated
once in the source, in the INVARIANT block above ``run_cli_subprocess``'s watchdog
poll loop.

HOW IT IS TESTED — thread identity, not wall clock
──────────────────────────────────────────────────
The primary assertion in every class below is categorical: every transcript
lookup records ``threading.get_ident()``, and the test asserts none of the
recorded idents equals the ident of the thread running the event loop.  This is
load-independent and encodes the property directly.

That choice is deliberate.  ``orchestrator/tests/test_liveness_boundary_gate.py``
records a documented history of load-flakiness in exactly this code — "6.98s wall
for a kill the watchdog itself measured at 0.1s — correct behaviour reported red
by scheduling noise outside the code under test" — naming seven prior tasks
(1836/1851/2320/2840/2921/2959/3491) burned by wall-clock proxies.  Exactly ONE
supplementary responsiveness test lives here, and its bound is categorical rather
than tuned; see its docstring.

OBSERVED CONFIG DIR, NOT PATCHED READERS.  No test patches a transcript reader.
Each writes the transcript it needs with ``write_transcript`` (or none, where the
run must find no file) and passes an ``ObservedConfigDir`` as
``TranscriptWatch.config_dir`` (both in ``_transcript_fixtures.py``).  Every
transcript read globs its config dir exactly once, so the dir's ``on_lookup``
callback runs once per read, on the thread doing the read: it records that
thread, and where a test needs it, holds the read, grows the transcript, or
completes the process from inside the read.  The real locator, reader and
predicates run on real JSONL, so a read site that moved back onto the loop is
caught whichever reader it calls.  The cost is that a lookup does not say which
read site it came from; each test's docstring states which lookups its run can
make.

ANCHOR POLICY.  Every reference to another file below names the enclosing
function, class or branch — never a line number.  Line pins into ``cli_invoke.py``
go stale on the next edit to either file and then send a reader chasing a failure
message into unrelated code; symbolic anchors survive.  Do not reintroduce them.
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _transcript_fixtures import (
    append_records,
    assert_no_hook_errors,
    assistant_record,
    confirmed_bash_launch,
    observed_config_dir,
    take_hook_errors,
    write_transcript,
)
from _watchdog_fakes import make_watchdog_proc, parse_kill_stderr

from shared.claude_runner import TranscriptWatch, run_cli_subprocess
from shared.watchdog_bounds import KillRegime

pytestmark = pytest.mark.medium


@pytest.fixture(autouse=True)
def _no_swallowed_hook_errors():
    """Fail a test whose ObservedConfigDir hook raised (the locator swallows it)."""
    take_hook_errors()
    yield
    assert_no_hook_errors()

# ── Fake process builders ───────────────────────────────────────────────────
# The hanging (watchdog-kill) proc is the shared one in _watchdog_fakes.py;
# the builders below are specific to this file's reads.


def _make_delayed_success_proc(
    delay_secs,
    stdout_bytes=b'{"type":"result","subtype":"success"}',
    *,
    reads_observed=None,
    min_reads=0,
    max_extra_wait_secs=2.0,
):
    """Return a proc whose communicate() sleeps *delay_secs* then succeeds once.

    Mirrors ``TestRunSubprocessWorkingRegimeProgressExtension._make_delayed_success_proc``
    (in test_claude_runner_watchdog.py).  Used where a test must observe the watchdog POLL
    reads: the run leaves the loop via ``comm_task in done`` and never enters
    the ``except TimeoutError:`` handler.

    READS GATE — why *delay_secs* alone is not enough.  A test that asserts "at
    least N reads happened" needs the process to stay pending across N watchdog
    iterations, and *delay_secs* only buys that by WALL-CLOCK proxy: it assumes
    the loop gets N turns inside the delay.  That assumption is exactly the one
    this module's header docstring warns against.  When the host is
    oversubscribed the loop is descheduled past *delay_secs*, its first
    ``asyncio.wait`` returns with ``comm_task`` already done, the loop ``break``s
    BEFORE the read, and the run ends with zero or one read — code under test
    entirely innocent (observed: a 0.7 s first poll at a patched 5 ms cadence,
    load average 57 on 32 cores).

    Passing *reads_observed* (the list the observed config dir's lookups append
    to) and *min_reads* makes the precondition causal instead: the process stays
    pending until the reads have actually been observed.  The wait is bounded by
    *max_extra_wait_secs* so a genuine regression — reads that never happen —
    still fails loudly on the caller's own assertion rather than hanging until
    the suite timeout.
    """

    async def communicate_side_effect(input=None):
        await asyncio.sleep(delay_secs)
        if reads_observed is not None:
            deadline = time.monotonic() + max_extra_wait_secs
            while len(reads_observed) < min_reads and time.monotonic() < deadline:
                await asyncio.sleep(0.005)
        return (stdout_bytes, b'')

    proc = MagicMock()
    proc.communicate = communicate_side_effect
    proc.terminate = MagicMock()
    proc.kill = MagicMock()
    proc.wait = AsyncMock()
    proc.returncode = 0
    proc.pid = 12345
    return proc


def _fake_exec_returning(proc):
    """An ``asyncio.create_subprocess_exec`` stand-in that yields *proc*."""

    async def fake_exec(*args, **kwargs):
        return proc

    return fake_exec


def _recording_config_dir(tmp_path, recorded: list[int], then=None):
    """A fresh config dir whose every transcript lookup appends the calling
    thread's ident to *recorded*, then runs *then* (if given) on that thread.

    Under ``asyncio.to_thread`` these list mutations happen on a worker thread;
    that stays correct because at most one read is in flight per
    ``run_cli_subprocess`` and the ``await`` establishes happens-before on both
    sides.  A future test firing CONCURRENT reads would need real
    synchronisation.
    """
    cfg_dir = tmp_path / 'cfg'
    cfg_dir.mkdir()

    def on_lookup():
        recorded.append(threading.get_ident())
        if then is not None:
            then()

    return observed_config_dir(cfg_dir, on_lookup)


def _patched_spawn(proc, **module_patches):
    """The spawn and group-kill stand-ins every test here needs, plus *module_patches*
    (cadence constants of ``shared.claude_runner``) — an ExitStack of patches."""
    stack = contextlib.ExitStack()
    stack.enter_context(
        patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=_fake_exec_returning(proc))
    )
    stack.enter_context(patch('shared.claude_runner.terminate_process_group', AsyncMock()))
    for name, value in module_patches.items():
        stack.enter_context(patch(f'shared.claude_runner.{name}', value))
    return stack


class TestStartupRegimePollOffLoop:
    """The startup-regime watchdog poll in ``run_cli_subprocess`` — the read inside
    ``if not seen_turn and config_dir and session_id:`` — must run off the loop."""

    async def test_startup_poll_reads_transcript_off_the_loop_thread(self, tmp_path):
        """Every startup-regime read runs on a worker thread.

        No transcript is written, so every read finds no file: ``seen_turn``
        never latches and every poll takes the ``if not seen_turn`` branch under
        test; an unreadable transcript also means the startup-wedge kill can
        never fire (B7 conservative degrade), so the run polls at the patched
        0.05s cadence for the process's whole 0.3s life.

        The process COMPLETES rather than hanging, so the run's lookups are the
        startup polls and the normal-exit read — the latter also on a worker
        thread, so it cannot hide a poll that ran on the loop.  The post-kill
        re-read is covered by TestTimeoutPathRereadOffLoop.
        """
        loop_ident = threading.get_ident()
        recorded: list[int] = []
        cfg_dir = _recording_config_dir(tmp_path, recorded)
        proc = _make_delayed_success_proc(0.3, reads_observed=recorded, min_reads=1)

        with _patched_spawn(proc, _WATCHDOG_POLL_SECS=0.05):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(
                    session_id=str(uuid.uuid4()), config_dir=cfg_dir, startup_grace_secs=0.05
                ),
            )

        assert result.timed_out is False, 'Expected a normal exit, not a kill'
        assert len(recorded) >= 2, (
            f'Expected at least one startup-regime poll read plus the normal-exit '
            f'read; got {len(recorded)} lookup(s)'
        )
        assert loop_ident not in recorded, (
            f'A transcript read ran on the event-loop thread ({loop_ident}) — '
            f'the startup-regime poll in run_cli_subprocess blocks the shared loop. '
            f'Recorded idents: {sorted(set(recorded))}'
        )

    async def test_startup_poll_does_not_block_the_event_loop(self, tmp_path):
        """Supplementary responsiveness check: the loop keeps running coroutines
        while a transcript read is in flight.

        A ticker coroutine increments a counter every ``await asyncio.sleep(0.005)``.
        The config dir's FIRST lookup — the first startup poll — snapshots that
        counter, does a single blocking ``time.sleep(0.5)``, snapshots again, and
        records the delta.

        WHY ``>= 1`` IS THE RIGHT BOUND — DO NOT "TIGHTEN" IT.  This is a
        categorical on-loop/off-loop discriminator, not a tuned wall-clock
        threshold.  If the read runs ON the loop, the ticker provably gets
        EXACTLY ZERO ticks during the 0.5s sleep — the loop cannot schedule
        anything.  If it runs off-loop, ~100 ticks are expected at a 5ms cadence
        over 0.5s, so ``>= 1`` carries roughly 50x headroom and is immune to the
        scheduling noise that made the wall-clock proxies at
        ``test_liveness_boundary_gate.py`` load-fragile.  Raising this
        bound would trade that structural guarantee for a load-sensitive one.
        """
        proc = make_watchdog_proc()
        ticks = [0]
        deltas: list[int] = []

        async def ticker():
            while True:
                await asyncio.sleep(0.005)
                ticks[0] += 1

        def block_first_read():
            if deltas:
                return
            before = ticks[0]
            time.sleep(0.5)
            deltas.append(ticks[0] - before)

        cfg_dir = tmp_path / 'cfg'
        cfg_dir.mkdir()
        observed = observed_config_dir(cfg_dir, block_first_read)

        ticker_task = asyncio.ensure_future(ticker())
        try:
            with _patched_spawn(proc, _WATCHDOG_POLL_SECS=0.05):
                await run_cli_subprocess(
                    ['fake'], cwd=tmp_path, env={},
                    backend='claude', model='opus', timeout_seconds=1.0,
                    transcript=TranscriptWatch(
                        session_id=str(uuid.uuid4()), config_dir=observed, startup_grace_secs=0.05
                    ),
                )
        finally:
            ticker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await ticker_task

        assert deltas, 'Expected the blocking transcript read to have run at least once'
        assert deltas[0] >= 1, (
            f'The event loop made ZERO progress during a 0.5s transcript read '
            f'(ticker delta={deltas[0]}) — the read is executing inline on the loop. '
            f'Off-loop, ~100 ticks are expected at a 5ms cadence.'
        )


class TestWorkingRegimeExtensionPollOffLoop:
    """The working-regime progress-extension poll in ``run_cli_subprocess`` — the read
    inside ``elif extension_engaged and config_dir and session_id:`` — must run off
    the loop.

    THIS IS THE HIGHEST-VALUE SITE IN PRODUCTION.
    ``orchestrator/src/orchestrator/workflow.py`` passes BOTH ``working_idle_secs``
    and ``absolute_cap_secs`` for every role, so ``extension_engaged`` latches for
    every agent and this branch fires every ``_WATCHDOG_WORKING_POLL_SECS`` (60s)
    for the entire multi-minute-to-multi-hour working lifetime of every concurrent
    agent — unlike the startup-regime branch, which stops firing the moment
    ``seen_turn`` latches.
    """

    async def test_extension_poll_reads_transcript_off_the_loop_thread(self, tmp_path):
        """Every progress-extension read runs on a worker thread.

        Each lookup appends one assistant record before the read, so turn counts
        grow monotonically: ``seen_turn`` latches on read 1 and every later
        in-loop read takes the ``elif extension_engaged`` branch under test.
        Lookup index 0 is therefore the pre-latch ``if not seen_turn`` branch
        (already covered by TestStartupRegimePollOffLoop) and the last is the
        normal-exit read; at least three lookups therefore means at least one
        read through the branch this test exists for.

        BOTH ``working_idle_secs`` and ``absolute_cap_secs`` are passed — the live
        orchestrator configuration, and the precondition for ``extension_engaged``.
        That the run survives well past ``timeout_seconds=0.1`` and exits normally
        is itself proof the extension regime engaged: without it, the flat 0.1s
        ceiling would have killed the 0.3s process.

        The process COMPLETES rather than hanging: a cap/idle kill would route
        through the ``except TimeoutError:`` handler, a site
        TestTimeoutPathRereadOffLoop covers.
        """
        loop_ident = threading.get_ident()
        sid = str(uuid.uuid4())
        recorded: list[int] = []
        cfg_dir = _recording_config_dir(
            tmp_path, recorded, then=lambda: append_records(transcript, [assistant_record([])])
        )
        transcript = write_transcript(cfg_dir, sid, [])
        # min_reads=2 makes the two in-loop reads causal rather than a wall-clock
        # bet; the gate's 2.0s bound keeps the worst case (0.3 + 2.0 = 2.3s)
        # under absolute_cap_secs=5.0.
        proc = _make_delayed_success_proc(0.3, reads_observed=recorded, min_reads=2)

        with _patched_spawn(proc, _WATCHDOG_POLL_SECS=0.02, _WATCHDOG_WORKING_POLL_SECS=0.02):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(
                    session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.02,
                    working_idle_secs=10.0, absolute_cap_secs=5.0,
                ),
            )

        assert result.timed_out is False, (
            'Expected the productive run to survive the 0.1s flat ceiling and exit '
            'normally — if it was killed, extension_engaged never latched and the '
            'elif branch under test never ran.'
        )
        assert result.duration_ms >= 100, (
            f'Expected the run to outlive the old 0.1s ceiling (proving the extension '
            f'regime engaged), got duration_ms={result.duration_ms}'
        )
        assert len(recorded) >= 3, (
            f'Expected at least one read through the elif extension branch between '
            f'the pre-latch read and the normal-exit read; only {len(recorded)} '
            f'lookup(s) happened.'
        )
        assert loop_ident not in recorded, (
            f'A transcript read ran on the event-loop thread ({loop_ident}) — '
            f'the working-regime progress-extension poll in run_cli_subprocess blocks '
            f'the shared loop for every agent, for its entire working lifetime. '
            f'Recorded idents: {sorted(set(recorded))}'
        )


class TestStartupCompletionReadOffLoop:
    """The startup-completion predicate read at ``run_cli_subprocess``'s startup-kill site.

    It runs only when a server-error extension is set and the grace has passed
    on an explicit 0-turn read.  The transcript holds one ``user`` record and no
    assistant turn: the polls read 0 turns, and the predicate reads a started
    session, so the kill moves to the extension and names it.  That name is the
    proof the predicate read happened.
    """

    async def test_startup_completion_read_runs_off_the_loop_thread(self, tmp_path):
        loop_ident = threading.get_ident()
        sid = str(uuid.uuid4())
        recorded: list[int] = []
        cfg_dir = _recording_config_dir(tmp_path, recorded)
        write_transcript(cfg_dir, sid, [{'type': 'user'}])

        with _patched_spawn(make_watchdog_proc()):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(
                    session_id=sid, config_dir=cfg_dir,
                    startup_grace_secs=0.05, server_error_startup_grace_secs=0.2,
                ),
            )

        assert result.timed_out is True
        _, regime, _, _ = parse_kill_stderr(result.stderr)
        assert regime == KillRegime.SERVER_ERROR_STARTUP_GRACE.value, (
            f'Expected the kill to name the extended bound, which only a predicate '
            f'read answering True selects; got {regime!r}'
        )
        # The kill regime proves the predicate read HAPPENED; this proves the
        # observed config dir SAW the reads, without which the thread-identity
        # assertion below would pass vacuously on an empty list.  At least one
        # 0-turn poll precedes the predicate read, so two lookups is the floor.
        assert len(recorded) >= 2, (
            f'Expected the observed config dir to see the 0-turn poll and the '
            f'startup-completion predicate read; got {len(recorded)} lookup(s).'
        )
        assert loop_ident not in recorded, (
            f'A transcript read (the startup-completion predicate among them) ran on '
            f'the event-loop thread ({loop_ident}). '
            f'Recorded idents: {sorted(set(recorded))}'
        )


class TestTimeoutPathRereadOffLoop:
    """The one-shot post-kill re-read inside ``run_cli_subprocess``'s
    ``except TimeoutError:`` handler must run off the loop.

    This read stamps ``transcript_turns`` (surfaced in
    ``classify_agent_failure``'s ``diagnostic_detail``) and ``model_id`` onto the
    returned ``SubprocessResult`` — so both values must still arrive intact
    across the thread hop, not just off-loop.

    NOTE ON ISOLATION.  The transcript holds seven assistant turns, so the first
    startup poll latches ``seen_turn`` and no later poll reads (the extension is
    not engaged); the flat ``timeout_seconds`` ceiling then kills the run.  The
    run's lookups are therefore exactly that first poll and the handler's
    re-read.
    """

    async def test_timeout_path_transcript_reread_runs_off_the_loop_thread(self, tmp_path):
        """The post-kill re-read runs on a worker thread, ONCE, and both derived
        signals still fall out of the thread-returned list."""
        loop_ident = threading.get_ident()
        sid = str(uuid.uuid4())
        recorded: list[int] = []
        cfg_dir = _recording_config_dir(tmp_path, recorded)
        write_transcript(
            cfg_dir, sid, [{'type': 'assistant', 'message': {'model': 'claude-sonnet-5'}}] * 7
        )

        with _patched_spawn(make_watchdog_proc(), _WATCHDOG_POLL_SECS=0.05):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.4,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.05),
            )

        assert result.timed_out is True, 'Expected the ceiling kill to fire'
        assert len(recorded) == 2, (
            f'Expected the latching poll and exactly ONE post-kill transcript read '
            f'feeding both stamped signals; got {len(recorded)} lookup(s).'
        )
        assert loop_ident not in recorded, (
            f'A transcript read ran on the event-loop thread ({loop_ident}) — the '
            f'post-kill re-read in the except-TimeoutError handler blocks the shared '
            f'loop. '
            f'Recorded idents: {sorted(set(recorded))}'
        )
        assert result.transcript_turns == 7, (
            f'Expected the assistant-turn count derived from the thread-returned list, '
            f'got transcript_turns={result.transcript_turns}'
        )
        assert result.model_id == 'claude-sonnet-5', (
            f'Expected the served model id derived from the same list, got {result.model_id!r}'
        )

    async def test_timeout_path_skips_read_when_session_id_missing(self, tmp_path):
        """PRESERVATION GUARD (expected to pass before and after the change).

        With ``session_id=None`` the ``if (config_dir and session_id)`` guard
        short-circuits: no read happens at all, so no thread hop is paid when
        there is nothing to read, and ``transcript_turns`` stays None.  Mirrors
        ``test_run_subprocess_transcript_turns_none_when_no_session_id``
        (in test_claude_runner_watchdog.py).
        """
        recorded: list[int] = []
        cfg_dir = _recording_config_dir(tmp_path, recorded)

        with _patched_spawn(make_watchdog_proc(), _WATCHDOG_POLL_SECS=0.05):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.4,
                transcript=TranscriptWatch(session_id=None, config_dir=cfg_dir, startup_grace_secs=0.05),
            )

        assert result.timed_out is True, 'Expected the ceiling kill to fire'
        assert recorded == [], (
            f'No transcript read may be attempted without a session_id — the guard '
            f'must short-circuit before any to_thread hop. Recorded {len(recorded)} lookup(s).'
        )
        assert result.transcript_turns is None, (
            f'Expected transcript_turns=None with no session_id, got {result.transcript_turns}'
        )


# ── Normal-exit fixture ─────────────────────────────────────────────────────
# Two assistant records, the second launching a background task, then the
# result confirming the launch, which nothing reaps.  Built from the
# _transcript_fixtures confirmed launch that
# TestDetectEndedAwaitingBackground::test_single_abandoned_launch_is_true
# (in test_cli_invoke_background.py) pins, so the expected
# ended_awaiting_background value is one the detector's own suite already
# pins, not one invented here.
#   → transcript_turns == 2 (two type='assistant' records)
#   → ended_awaiting_background is True (launch never followed by a reap)
_ABANDONED_LAUNCH_RECORDS = [
    assistant_record([{'type': 'text', 'text': 'kick off the long build'}]),
    *confirmed_bash_launch(command='./occt-test.sh'),
]


class TestMcpWatchReadOffLoop:
    """The MCP-watch read in ``run_cli_subprocess`` — ``read_transcript_records``
    inside the poll loop while ``TranscriptWatch.required_mcp_servers`` is armed
    (task 14083) — must run off the loop.

    No transcript is written, so the watch never settles and reads on every
    poll, and so does the startup poll before it: each loop iteration makes two
    lookups, the startup poll's then the MCP watch's, and the normal exit one
    more.  The process stays pending until four in-loop lookups are observed,
    which is two iterations and so two MCP-watch reads.
    """

    async def test_mcp_watch_reads_transcript_off_the_loop_thread(self, tmp_path):
        loop_ident = threading.get_ident()
        recorded: list[int] = []
        cfg_dir = _recording_config_dir(tmp_path, recorded)
        proc = _make_delayed_success_proc(0.05, reads_observed=recorded, min_reads=4)

        with _patched_spawn(proc, _WATCHDOG_POLL_SECS=0.02):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(
                    session_id=str(uuid.uuid4()),
                    config_dir=cfg_dir,
                    required_mcp_servers=frozenset({'plan-tools'}),
                ),
            )

        assert result.timed_out is False, 'Expected a normal exit, not a kill'
        assert len(recorded) >= 5, (
            f'Expected two loop iterations of a startup poll and an MCP-watch read, '
            f'plus the normal-exit read; got {len(recorded)} lookup(s)'
        )
        assert loop_ident not in recorded, (
            f'A transcript read ran on the event-loop thread ({loop_ident}) — '
            f'the MCP-watch read in run_cli_subprocess blocks the shared loop. '
            f'Recorded idents: {sorted(set(recorded))}'
        )


class TestNormalExitReadOffLoop:
    """The normal-exit ``read_transcript_records`` call in ``run_cli_subprocess`` —
    after the watchdog loop, outside both try blocks — must run off the loop.

    This site had NO direct assertion anywhere in the repo before task 3925.

    NOTE ON ISOLATION.  The process completes after 0.02s and the unpatched
    5s poll cadence means the loop's first ``asyncio.wait`` returns on that
    completion, before any poll read; so the run's one lookup is the
    normal-exit read.
    """

    async def test_normal_exit_transcript_read_runs_off_the_loop_thread(self, tmp_path):
        """The normal-exit read runs on a worker thread, once, and both derived
        signals still fall out of the thread-returned list.

        ``len(recorded) == 1`` pins the task-2761 no-double-I/O property: ONE
        read feeds BOTH ``transcript_turns`` and ``ended_awaiting_background``.
        That property must survive the thread hop — a refactor that offloaded
        each derivation separately would read the file twice and still pass every
        other assertion here.
        """
        loop_ident = threading.get_ident()
        sid = str(uuid.uuid4())
        recorded: list[int] = []
        cfg_dir = _recording_config_dir(tmp_path, recorded)
        write_transcript(cfg_dir, sid, _ABANDONED_LAUNCH_RECORDS)

        with _patched_spawn(_make_delayed_success_proc(0.02)):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir),
            )

        assert result.timed_out is False, 'Expected a normal exit, not a kill'
        assert len(recorded) == 1, (
            f'Expected exactly ONE normal-exit transcript read feeding both derived '
            f'signals (task 2761 no-double-I/O); got {len(recorded)} lookup(s).'
        )
        assert loop_ident not in recorded, (
            f'read_transcript_records ran on the event-loop thread ({loop_ident}) — the '
            f'normal-exit read in run_cli_subprocess blocks the shared loop. '
            f'Recorded idents: {sorted(set(recorded))}'
        )
        assert result.transcript_turns == 2, (
            f'Expected the assistant-turn count derived from the thread-returned list, '
            f'got {result.transcript_turns}'
        )
        assert result.ended_awaiting_background is True, (
            'Expected the abandoned-background-launch tail to be detected from the '
            'thread-returned list — both post-read derivation passes must still work.'
        )

    async def test_normal_exit_skips_read_when_config_dir_missing(self, tmp_path):
        """PRESERVATION GUARD (expected to pass before and after the change).

        With ``config_dir=None`` the ``if (config_dir and session_id)`` guard
        short-circuits and both signals take their documented fail-safe
        defaults (``transcript_turns=None``, ``ended_awaiting_background=False``).
        With no config dir there is nothing to observe a lookup on, so this
        pins the defaults only; the session-id twin above pins the
        short-circuit itself.
        """
        with _patched_spawn(_make_delayed_success_proc(0.02)):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=str(uuid.uuid4()), config_dir=None),
            )

        assert result.timed_out is False, 'Expected a normal exit, not a kill'
        assert result.transcript_turns is None, (
            f'Expected the fail-safe default transcript_turns=None, got {result.transcript_turns}'
        )
        assert result.ended_awaiting_background is False, (
            'Expected the fail-safe default ended_awaiting_background=False'
        )


class TestCompletionRecheckAfterOffLoopRead:
    """The ``if comm_task.done(): break`` re-check after the off-loop poll reads.

    This is the subtlest change on the branch and the one the other tests reach
    only by scheduling accident.  Moving the poll reads off the loop turned them
    into ``await``s — a yield point that did not exist while they were synchronous
    — so ``comm_task`` can now finish WHILE a read is in flight.  Without the
    re-check the run falls through to the kill checks and cancels an
    already-finished task, reporting ``timed_out=True`` and discarding a
    successful run's stdout.

    DETERMINISM.  Nothing here races on wall-clock time.  The fake
    ``communicate()`` blocks on an ``asyncio.Event`` that ONLY the first
    transcript lookup can set, and that lookup (running on the worker thread)
    then blocks on a ``threading.Event`` that ``communicate()`` sets as its last
    act before returning.  So the completion is forced to land inside the read's
    ``await`` window, in this order:

      1. worker thread ``call_soon_threadsafe(comm_gate.set)`` → returns to the loop
      2. loop runs ``comm_gate.set()`` → schedules the communicate task's step
      3. loop runs that step → ``comm_returned.set()``, coroutine returns,
         ``comm_task`` is marked done IN THAT SAME CALLBACK
      4. worker thread (woken by step 3) finishes the read; the executor
         future's completion is delivered by a ``call_soon_threadsafe`` enqueued
         AFTER step 3's callback, so FIFO ordering on the loop's ready queue
         guarantees the main task only resumes once ``comm_task.done()`` is
         already True.

    The ordering rests on the loop being single-threaded and its ready queue being
    FIFO, not on any sleep — step 4's callback cannot preempt step 3's, which is
    already executing.

    DISCRIMINATION.  ``startup_grace_secs=0.0`` with a transcript of zero
    assistant turns arms the startup-wedge kill on the very first poll, so code
    without the re-check reaches ``raise TimeoutError`` and returns
    ``timed_out=True`` with the stdout discarded.
    """

    async def test_completion_during_the_off_loop_read_is_taken_as_a_normal_exit(
        self, tmp_path
    ):
        loop = asyncio.get_running_loop()
        sid = str(uuid.uuid4())

        comm_gate = asyncio.Event()  # loop-side: released by the worker thread
        comm_returned = threading.Event()  # thread-side: set by communicate()
        stdout_bytes = b'{"type":"result","subtype":"success"}'

        async def communicate_side_effect(input=None):
            await comm_gate.wait()
            comm_returned.set()
            return (stdout_bytes, b'')

        proc = MagicMock()
        proc.communicate = communicate_side_effect
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        proc.returncode = 0
        proc.pid = 12345

        reads: list[int] = []
        released: list[bool] = []

        def complete_inside_first_read():
            """Complete comm_task from inside the first read; later reads pass."""
            if len(reads) > 1:
                return
            loop.call_soon_threadsafe(comm_gate.set)
            # Bounded so a broken handshake fails the assertion below instead of
            # hanging the suite; it is never reached on the happy path.
            released.append(comm_returned.wait(timeout=10.0))

        cfg_dir = _recording_config_dir(tmp_path, reads, then=complete_inside_first_read)
        write_transcript(cfg_dir, sid, [{'type': 'user'}])

        with _patched_spawn(proc, _WATCHDOG_POLL_SECS=0.02):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.0),
            )

        # Ordered so the property under test fails FIRST: the handshake check is a
        # guard against a vacuous pass (a run that never put the completion inside
        # the read window), not the thing being asserted.
        assert released[:1] == [True], (
            f'The handshake did not complete — communicate() never returned inside the '
            f'first read window, so this run did not exercise the re-check at all. '
            f'released={released}'
        )
        assert result.timed_out is False, (
            'comm_task completed DURING the off-loop poll read, but the run was '
            'reported as timed out — the completion re-check after the read did not '
            'fire, so an already-finished task was cancelled by the startup-wedge kill.'
        )
        assert result.stdout == stdout_bytes.decode(), (
            f'The completed run\'s stdout must survive the re-check path — a fall-through '
            f'to the kill block discards the real result envelope. '
            f'Got {result.stdout!r}'
        )
        assert len(reads) == 2, (
            f'Expected exactly two lookups: the one watchdog poll read, which the run '
            f'must leave the loop after, and the read that follows the loop. '
            f'Got {len(reads)}'
        )
