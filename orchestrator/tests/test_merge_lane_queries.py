"""The merge lane's query port (PRD ``plans/review-all-s3-escalation-server-and-queue-boundary-prd.md`` C1).

``orchestrator.merge_lane.queries`` is the typed contract the merge tools and
the dedupe gate read the lane through: the ``MergeLaneQueries`` Protocol, the
two frozen state records it answers with, and ``QueryUnavailable``, raised
when the lane cannot answer now. The records refuse, at construction, a state
outside their ``shared.merge_state`` partition, so no raw string, empty value
or epistemic state crosses the port. ``QueryUnavailable`` keeps the query
that raised and that query's call arguments as structured facts.

Every case here drives the public names only.
"""
from __future__ import annotations

import copy
import dataclasses
import operator
import pickle
from collections.abc import Callable
from pathlib import Path

import pytest
from shared.merge_state import LIVE_STATES, TERMINAL_STATES, MergeReason, MergeState

from orchestrator.merge_lane.queries import (
    LiveRequestState,
    MergeLaneQueries,
    QueryUnavailable,
    TerminalRequestState,
)


def live(state: MergeState, *, request_id: str = 'mr-1') -> LiveRequestState:
    return LiveRequestState(
        request_id=request_id,
        branch='591',
        task_id='591',
        state=state,
        position=0,
        enqueued_at=100.0,
        verify_started_at=None,
        waiter_alive=True,
    )


def terminal(
    state: MergeState, *, reason: MergeReason | None = None, request_id: str = 'mr-1',
) -> TerminalRequestState:
    return TerminalRequestState(request_id=request_id, state=state, reason=reason, at=200.0)


def pickled(err: QueryUnavailable) -> QueryUnavailable:
    return pickle.loads(pickle.dumps(err))


class TestLiveRequestState:
    @pytest.mark.parametrize('state', sorted(LIVE_STATES))
    def test_a_live_state_is_kept(self, state: MergeState) -> None:
        record = live(state)

        assert record.state is state
        assert record.request_id == 'mr-1'
        assert record.branch == '591'
        assert record.waiter_alive is True

    @pytest.mark.parametrize(
        'state',
        [MergeState.done, MergeState.unknown, 'queued', ''],
        ids=['terminal', 'epistemic', 'raw-string-of-a-live-member', 'empty'],
    )
    def test_a_state_outside_the_live_partition_is_refused(self, state: object) -> None:
        valid = live(MergeState.queued)

        with pytest.raises(ValueError) as caught:
            dataclasses.replace(valid, state=state)

        message = str(caught.value)
        assert 'LiveRequestState' in message
        assert repr(state) in message


class TestTerminalRequestState:
    @pytest.mark.parametrize('state', sorted(TERMINAL_STATES))
    def test_a_terminal_state_is_kept(self, state: MergeState) -> None:
        record = terminal(state)

        assert record.state is state
        assert record.reason is None
        assert record.at == 200.0

    @pytest.mark.parametrize(
        'state',
        [MergeState.queued, MergeState.no_record, 'done'],
        ids=['live', 'epistemic', 'raw-string-of-a-terminal-member'],
    )
    def test_a_state_outside_the_terminal_partition_is_refused(self, state: object) -> None:
        valid = terminal(MergeState.done)

        with pytest.raises(ValueError) as caught:
            dataclasses.replace(valid, state=state)

        message = str(caught.value)
        assert 'TerminalRequestState' in message
        assert repr(state) in message

    def test_a_reason_member_is_kept(self) -> None:
        record = terminal(MergeState.blocked, reason=MergeReason.probe_failed)

        assert record.reason is MergeReason.probe_failed

    def test_a_raw_reason_string_is_refused(self) -> None:
        valid = terminal(MergeState.blocked)

        with pytest.raises(ValueError) as caught:
            dataclasses.replace(valid, reason='probe_failed')

        message = str(caught.value)
        assert 'TerminalRequestState' in message
        assert repr('probe_failed') in message


class TestRecordsAreKeywordOnly:
    @pytest.mark.parametrize(
        'record',
        [live(MergeState.queued), terminal(MergeState.done)],
        ids=['live', 'terminal'],
    )
    def test_positional_construction_is_refused(
        self, record: LiveRequestState | TerminalRequestState,
    ) -> None:
        values = [getattr(record, field.name) for field in dataclasses.fields(record)]

        pytest.raises(TypeError, type(record), *values)


class TestRecordsAreImmutable:
    @pytest.mark.parametrize(
        'record',
        [live(MergeState.queued), terminal(MergeState.done)],
        ids=['live', 'terminal'],
    )
    def test_every_field_refuses_assignment(
        self, record: LiveRequestState | TerminalRequestState,
    ) -> None:
        for field in dataclasses.fields(record):
            pytest.raises(
                dataclasses.FrozenInstanceError, setattr, record, field.name, None,
            )


class TestQueryUnavailable:
    def test_it_keeps_the_query_its_arguments_and_the_reason(self) -> None:
        err = QueryUnavailable(
            'live_request_state', {'request_id': 'mr-1'}, reason='journal unreadable',
        )

        assert isinstance(err, RuntimeError)
        assert err.query == 'live_request_state'
        assert err.arguments == {'request_id': 'mr-1'}
        assert err.reason == 'journal unreadable'

    def test_its_message_names_the_query_its_arguments_and_the_reason(self) -> None:
        err = QueryUnavailable(
            'live_request_state', {'request_id': 'mr-1'}, reason='journal unreadable',
        )

        message = str(err)
        assert 'live_request_state' in message
        assert 'request_id' in message
        assert 'mr-1' in message
        assert 'journal unreadable' in message

    def test_its_arguments_are_a_read_only_copy(self) -> None:
        arguments: dict[str, object] = {'branch': '591', 'task_id': None}
        err = QueryUnavailable('live_states_for', arguments, reason='registry closed')

        arguments['branch'] = '592'

        assert err.arguments == {'branch': '591', 'task_id': None}
        pytest.raises(TypeError, operator.setitem, err.arguments, 'branch', '593')
        assert err.arguments == {'branch': '591', 'task_id': None}

    @pytest.mark.parametrize('round_trip', [copy.copy, pickled], ids=['copy', 'pickle'])
    def test_it_survives_a_copy_and_a_pickle(
        self, round_trip: Callable[[QueryUnavailable], QueryUnavailable],
    ) -> None:
        err = QueryUnavailable(
            'terminal_state', {'request_id': 'mr-1'}, reason='journal unreadable',
        )

        again = round_trip(err)

        assert type(again) is QueryUnavailable
        assert (again.query, again.arguments, again.reason, str(again)) == (
            'terminal_state', {'request_id': 'mr-1'}, 'journal unreadable', str(err),
        )
        pytest.raises(TypeError, operator.setitem, again.arguments, 'request_id', 'mr-2')


class _ConformingLane:
    """The smallest view that satisfies the Protocol.

    Behaviour belongs to S6 μ's implementation and is tested there.
    """

    def live_request_state(self, request_id: str) -> LiveRequestState | None:
        return None

    def live_states_for(
        self, *, branch: str | None = None, task_id: str | None = None,
    ) -> tuple[LiveRequestState, ...]:
        return ()

    def owns_merge_worktree(self, path: Path) -> bool:
        return False

    def terminal_state(self, request_id: str) -> TerminalRequestState | None:
        return None


# Pyright checks this binding: a view with the Protocol's four methods
# conforms to it (INV-1: one typed Protocol both sides check against).
_LANE: MergeLaneQueries = _ConformingLane()
