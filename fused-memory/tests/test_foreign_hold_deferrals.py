"""ForeignHoldGate / ForeignHoldDeferrals: the groups the durable queue defers
because another process holds their identity hold (task 13036, PRD γ).

The gate and the holder lookup are fakes and the clock is a FakeClock, so
every since, age and alarm is exact; no process holds anything here.
"""
from __future__ import annotations

import asyncio
import logging
import threading
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from _json_event_records import json_event_records
from shared.testing_fake_clock import FakeClock

from fused_memory.backends.identity_holds import Holder
from fused_memory.services.foreign_hold_deferrals import ForeignHoldDeferrals, ForeignHoldGate

_LOGGER = 'fused_memory.services.foreign_hold_deferrals'
_CLOCK_START = 1_800_000_000.0
_SINCE = datetime.fromtimestamp(_CLOCK_START, tz=UTC).isoformat()
_ALARM_S = 60.0
_THREAD_HANDOFF_BOUND_S = 5.0


class _Holders:
    """holder_of: answers the holder set for each group, recording the thread it ran on."""

    def __init__(self, **holders: Holder | None) -> None:
        self.holders = dict(holders)
        self.threads: list[int] = []

    def __call__(self, group_id: str) -> Holder | None:
        self.threads.append(threading.get_ident())
        return self.holders.get(group_id)


def _deferrals(
    holder_of=None, *, claim_gate=lambda _group_id: True, clock: FakeClock | None = None,
) -> ForeignHoldDeferrals:
    gate = ForeignHoldGate(
        claim_gate=claim_gate,
        holder_of=_Holders(g=Holder(pid=4242, state='S')) if holder_of is None else holder_of,
        poll_seconds=0.5,
        alarm_after_seconds=_ALARM_S,
    )
    return ForeignHoldDeferrals(gate, clock=FakeClock(_CLOCK_START) if clock is None else clock)


@pytest.fixture
def events(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.INFO, logger=_LOGGER)
    return caplog


class TestForeignHoldGate:
    @pytest.mark.parametrize('value', [0, -1.0])
    @pytest.mark.parametrize('field', ['poll_seconds', 'alarm_after_seconds'])
    def test_a_non_positive_bound_is_refused_naming_the_field_and_value(self, field, value):
        bounds = {'poll_seconds': 1.0, 'alarm_after_seconds': 1800.0, field: value}

        with pytest.raises(ValueError, match=field) as exc_info:
            ForeignHoldGate(claim_gate=lambda _g: False, holder_of=lambda _g: None, **bounds)

        assert repr(value) in str(exc_info.value)

    def test_the_poll_is_the_gates(self):
        assert _deferrals().poll_seconds == 0.5


class TestClaimBlocked:
    def test_no_gate_never_blocks(self):
        assert ForeignHoldDeferrals(None, clock=FakeClock()).claim_blocked('g') is False

    @pytest.mark.parametrize('answer', [True, False])
    def test_a_gate_answers_for_its_group(self, answer):
        asked: list[str] = []

        def gate(group_id: str) -> bool:
            asked.append(group_id)
            return answer

        assert _deferrals(claim_gate=gate).claim_blocked('g') is answer
        assert asked == ['g']

    def test_a_raising_gate_fails_open_with_one_warning(self, events):
        def gate(_group_id: str) -> bool:
            raise OSError('no abstract sockets here')

        assert _deferrals(claim_gate=gate).claim_blocked('g') is False

        (failed,) = json_event_records(events, 'queue_foreign_hold_gate_failed', level=logging.WARNING)
        assert failed['group'] == 'g'
        assert 'no abstract sockets here' in str(failed['error'])

    def test_a_non_bool_answer_fails_open_with_one_warning(self, events):
        answer = MagicMock()

        assert _deferrals(claim_gate=lambda _g: answer).claim_blocked('g') is False

        (failed,) = json_event_records(events, 'queue_foreign_hold_gate_failed', level=logging.WARNING)
        assert failed['group'] == 'g'
        assert repr(answer) in str(failed['error'])


class TestHeld:
    @pytest.mark.asyncio
    async def test_the_first_held_logs_the_start_naming_the_holder(self, events):
        deferrals = _deferrals()

        await deferrals.held('g')

        assert json_event_records(events, 'queue_foreign_hold_deferral_started', level=logging.INFO) == [{
            'group': 'g', 'holder_pid': 4242, 'holder_state': 'S', 'since': _SINCE,
        }]

    @pytest.mark.asyncio
    async def test_the_view_reads_the_holder_live(self, events):
        holders = _Holders(g=Holder(pid=4242, state='S'))
        deferrals = _deferrals(holders)
        await deferrals.held('g')

        assert await deferrals.view('g') == {'pid': 4242, 'state': 'S', 'since': _SINCE}
        holders.holders['g'] = Holder(pid=4242, state='T')
        assert await deferrals.view('g') == {'pid': 4242, 'state': 'T', 'since': _SINCE}

    @pytest.mark.asyncio
    async def test_concurrent_helds_open_one_deferral(self, events):
        deferrals = _deferrals()

        await asyncio.gather(deferrals.held('g'), deferrals.held('g'))

        assert len(json_event_records(events, 'queue_foreign_hold_deferral_started')) == 1

    @pytest.mark.asyncio
    async def test_repeated_helds_up_to_the_alarm_age_log_nothing_more(self, events):
        clock = FakeClock(_CLOCK_START)
        deferrals = _deferrals(clock=clock)

        await deferrals.held('g')
        clock.advance(_ALARM_S)
        await deferrals.held('g')

        assert len(json_event_records(events, 'queue_foreign_hold_deferral_started')) == 1
        assert json_event_records(events, 'queue_foreign_hold_alarm') == []

    @pytest.mark.asyncio
    async def test_past_the_alarm_age_one_warning_names_the_holder_read_at_alarm_time(
        self, events,
    ):
        clock = FakeClock(_CLOCK_START)
        holders = _Holders(g=Holder(pid=4242, state='S'))
        deferrals = _deferrals(holders, clock=clock)

        await deferrals.held('g')
        holders.holders['g'] = Holder(pid=4242, state='T')
        clock.advance(_ALARM_S + 1)
        await deferrals.held('g')
        clock.advance(_ALARM_S + 1)
        await deferrals.held('g')
        await deferrals.held('g')

        assert json_event_records(events, 'queue_foreign_hold_alarm', level=logging.WARNING) == [{
            'group': 'g',
            'holder_pid': 4242,
            'holder_state': 'T',
            'deferred_s': _ALARM_S + 1,
            'alarm_after_s': _ALARM_S,
        }]

    @pytest.mark.asyncio
    async def test_the_holder_is_read_off_the_loop(self):
        holders = _Holders(g=Holder(pid=4242, state='S'))
        deferrals = _deferrals(holders)

        await deferrals.held('g')
        await deferrals.view('g')

        assert holders.threads
        assert threading.get_ident() not in holders.threads


class TestReleased:
    @pytest.mark.asyncio
    async def test_a_release_logs_the_end_naming_the_holder_recorded_at_start(self, events):
        clock = FakeClock(_CLOCK_START)
        holders = _Holders(g=Holder(pid=4242, state='S'))
        deferrals = _deferrals(holders, clock=clock)
        await deferrals.held('g')
        holders.holders['g'] = Holder(pid=7, state='R')
        clock.advance(2.5)

        deferrals.released('g')

        assert json_event_records(events, 'queue_foreign_hold_deferral_ended', level=logging.INFO) == [{
            'group': 'g', 'holder_pid': 4242, 'holder_state': 'S', 'deferred_s': 2.5,
        }]
        assert await deferrals.view('g') is None

    def test_a_release_with_no_open_deferral_logs_nothing(self, events):
        deferrals = _deferrals()

        deferrals.released('g')

        assert events.records == []

    @pytest.mark.asyncio
    async def test_a_release_during_the_starts_holder_read_logs_the_end_after_the_start(
        self, events,
    ):
        reading, answer = threading.Event(), threading.Event()

        def holder_of(_group_id: str) -> Holder | None:
            reading.set()
            answer.wait(_THREAD_HANDOFF_BOUND_S)
            return Holder(pid=4242, state='S')

        deferrals = _deferrals(holder_of)
        starting = asyncio.create_task(deferrals.held('g'))
        assert await asyncio.to_thread(reading.wait, _THREAD_HANDOFF_BOUND_S)
        deferrals.released('g')
        answer.set()
        await starting

        logged = [
            record.getMessage().split(':', 1)[0]
            for record in events.records
            if record.getMessage().startswith('queue_foreign_hold_deferral_')
        ]
        assert logged == ['queue_foreign_hold_deferral_started', 'queue_foreign_hold_deferral_ended']
        assert await deferrals.view('g') is None

    @pytest.mark.asyncio
    async def test_a_later_deferral_of_the_group_can_alarm_again(self, events):
        clock = FakeClock(_CLOCK_START)
        deferrals = _deferrals(clock=clock)

        for _ in range(2):
            await deferrals.held('g')
            clock.advance(_ALARM_S + 1)
            await deferrals.held('g')
            deferrals.released('g')

        assert len(json_event_records(events, 'queue_foreign_hold_alarm')) == 2
        assert len(json_event_records(events, 'queue_foreign_hold_deferral_started')) == 2
        assert len(json_event_records(events, 'queue_foreign_hold_deferral_ended')) == 2


class TestDeferredAtLock:
    @pytest.mark.asyncio
    async def test_the_open_deferral_continues_with_its_since(self, events):
        clock = FakeClock(_CLOCK_START)
        deferrals = _deferrals(clock=clock)
        await deferrals.held('g')
        clock.advance(1.0)

        await deferrals.deferred_at_lock('g')
        await deferrals.held('g')

        assert await deferrals.view('g') == {'pid': 4242, 'state': 'S', 'since': _SINCE}
        assert len(json_event_records(events, 'queue_foreign_hold_deferral_started')) == 1
        assert json_event_records(events, 'queue_foreign_hold_deferral_ended') == []

    @pytest.mark.asyncio
    async def test_past_the_alarm_age_it_raises_the_deferrals_one_alarm(self, events):
        clock = FakeClock(_CLOCK_START)
        deferrals = _deferrals(clock=clock)
        await deferrals.held('g')
        clock.advance(_ALARM_S + 1)

        await deferrals.deferred_at_lock('g')
        await deferrals.held('g')

        assert json_event_records(events, 'queue_foreign_hold_alarm', level=logging.WARNING) == [{
            'group': 'g',
            'holder_pid': 4242,
            'holder_state': 'S',
            'deferred_s': _ALARM_S + 1,
            'alarm_after_s': _ALARM_S,
        }]

    @pytest.mark.asyncio
    async def test_with_no_open_deferral_it_opens_none(self, events):
        deferrals = _deferrals()

        await deferrals.deferred_at_lock('g')

        assert events.records == []
        assert await deferrals.view('g') is None


class _ReadTogether:
    """holder_of: once *together* is set, each read waits at it for a concurrent read."""

    def __init__(self, holders: _Holders) -> None:
        self.holders = holders
        self.together: threading.Barrier | None = None

    def __call__(self, group_id: str) -> Holder | None:
        if self.together is not None:
            self.together.wait()
        return self.holders(group_id)


class TestViews:
    @pytest.mark.asyncio
    async def test_every_open_group_is_mapped_to_its_view(self):
        clock = FakeClock(_CLOCK_START)
        holders = _Holders(g=Holder(pid=4242, state='S'), h=Holder(pid=99, state='T'))
        deferrals = _deferrals(holders, clock=clock)

        assert await deferrals.views() == {}
        await deferrals.held('g')
        clock.advance(1.0)
        await deferrals.held('h')
        await deferrals.held('k')
        deferrals.released('k')

        assert await deferrals.views() == {
            'g': {'pid': 4242, 'state': 'S', 'since': _SINCE},
            'h': {
                'pid': 99,
                'state': 'T',
                'since': datetime.fromtimestamp(_CLOCK_START + 1.0, tz=UTC).isoformat(),
            },
        }

    @pytest.mark.asyncio
    async def test_the_open_groups_holders_are_read_concurrently(self):
        reads = _ReadTogether(_Holders(g=Holder(pid=4242, state='S'), h=Holder(pid=99, state='T')))
        deferrals = _deferrals(reads)
        await deferrals.held('g')
        await deferrals.held('h')
        reads.together = threading.Barrier(2, timeout=_THREAD_HANDOFF_BOUND_S)

        views = await deferrals.views()

        assert {group_id: view['pid'] for group_id, view in views.items()} == {'g': 4242, 'h': 99}


class TestUnreadableHolder:
    @pytest.mark.asyncio
    async def test_a_raising_holder_lookup_reads_as_unidentified_and_never_raises(self, events):
        clock = FakeClock(_CLOCK_START)

        def holder_of(_group_id: str) -> Holder | None:
            raise PermissionError('/proc is hidden')

        deferrals = _deferrals(holder_of, clock=clock)

        await deferrals.held('g')
        view = await deferrals.view('g')
        clock.advance(_ALARM_S + 1)
        await deferrals.held('g')

        assert json_event_records(events, 'queue_foreign_hold_deferral_started') == [{
            'group': 'g', 'holder_pid': None, 'holder_state': None, 'since': _SINCE,
        }]
        assert view == {'pid': None, 'state': None, 'since': _SINCE}
        (alarm,) = json_event_records(events, 'queue_foreign_hold_alarm')
        assert (alarm['holder_pid'], alarm['holder_state']) == (None, None)
        unread = json_event_records(events, 'queue_foreign_hold_holder_unread', level=logging.WARNING)
        assert unread and all(record['group'] == 'g' for record in unread)
        assert '/proc is hidden' in str(unread[0]['error'])
