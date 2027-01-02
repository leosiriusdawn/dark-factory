"""scripts/_merge_verify_runs.py over rows of the shape merge_lane_throughput.load_events returns."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta

from _merge_verify_runs import Verdict, VerifyRun, first_queued, read_verify_runs
from merge_verify_rows import cancelled, heartbeat, lease, queued, verified
from orchestrator.merge_lane.verify_cancellation import VerifyCancelCause

T0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def runs_of(verifies=(), cancels=(), *, queue=(), heartbeats=()) -> tuple[VerifyRun, ...]:
    return read_verify_runs(verifies, cancels, queued=queue, heartbeats=heartbeats)


class TestACompletedVerify:
    def test_a_batch_is_one_run_naming_every_member_and_starting_its_duration_before_the_row(self):
        row = verified('t1', ['mr-1', 'mr-2'], at(30), 600.0, runner='laptop', merge_sha='5a' * 20)

        (run,) = runs_of([row])

        assert run == VerifyRun(
            request_ids=('mr-1', 'mr-2'), merge_commit='5a' * 20, started_at=at(20), ended_at=at(30),
            ending=Verdict.GREEN, host='laptop',
        )
        assert run.secs == 600.0

    def test_a_verify_that_did_not_pass_ends_red(self):
        (run,) = runs_of([verified('t1', ['mr-1'], at(30), 600.0, passed=False)])

        assert run.ending is Verdict.RED

    def test_a_row_with_no_usable_duration_gives_no_run(self):
        rows = [verified('t1', ['mr-1'], at(30), 600.0, duration_ms=bad) for bad in (None, True, '600000')]

        assert runs_of(rows) == ()


class TestACancelledVerify:
    def test_it_is_the_run_of_the_request_its_task_had_queued_when_it_started(self):
        queue = [queued('t1', 'mr-1', at(0)), queued('t1', 'mr-2', at(10)), queued('t1', 'mr-3', at(25))]

        (run,) = runs_of(cancels=[cancelled('t1', at(30), 600.0, VerifyCancelCause.CASCADE, host='laptop')], queue=queue)

        assert run == VerifyRun(
            request_ids=('mr-2',), merge_commit=None, started_at=at(20), ended_at=at(30),
            ending=VerifyCancelCause.CASCADE, host='laptop',
        )

    def test_a_task_with_no_queue_row_before_the_start_leaves_the_run_naming_no_request(self):
        (run,) = runs_of(
            cancels=[cancelled('t1', at(30), 600.0, VerifyCancelCause.CASCADE)],
            queue=[queued('t1', 'mr-1', at(25)), queued('t2', 'mr-2', at(0))],
        )

        assert run.request_ids == ()
        assert run.secs == 600.0

    def test_a_row_with_no_recorded_start_and_one_its_decoder_refuses_give_no_run(self):
        refused = cancelled('t1', at(30), 600.0, VerifyCancelCause.CASCADE)
        refused['data']['cause'] = 'no_such_cause'

        assert runs_of(cancels=[cancelled('t1', at(30), None, VerifyCancelCause.ABANDONED), refused]) == ()


class TestTheHostOfACancel:
    """A verify of mr-1 that ran from minute 20 to minute 30."""

    QUEUE = [queued('t1', 'mr-1', at(0))]

    def host(self, recorded, *heartbeats):
        (run,) = runs_of(
            cancels=[cancelled('t1', at(30), 600.0, VerifyCancelCause.TIP_ADOPTED, host=recorded)],
            queue=self.QUEUE, heartbeats=heartbeats,
        )
        return run.host

    def test_a_recorded_host_stands_although_a_lease_names_another(self):
        assert self.host('laptop', heartbeat(at(25), [lease('local', 't1', 'mr-1')])) == 'laptop'

    def test_an_unrecorded_host_is_the_one_its_requests_leases_name(self):
        assert self.host(
            None, heartbeat(at(25), [lease('verify-trial', 't2', 'mr-2'), lease('local', 't1', 'mr-1')]),
        ) == 'local'

    def test_leases_of_other_requests_and_heartbeats_outside_the_verify_name_no_host(self):
        assert self.host(
            None,
            heartbeat(at(19), [lease('local', 't1', 'mr-1')]),
            heartbeat(at(25), [lease('verify-trial', 't1', 'mr-9')]),
            heartbeat(at(31), [lease('laptop', 't1', 'mr-1')]),
        ) is None


def test_the_runs_come_oldest_end_first_whatever_their_ending():
    runs = runs_of(
        [verified('t1', ['mr-1'], at(50), 60.0), verified('t1', ['mr-1'], at(10), 60.0)],
        [cancelled('t1', at(30), 60.0, VerifyCancelCause.SHUTDOWN)],
        queue=[queued('t1', 'mr-1', at(0))],
    )

    assert [run.ended_at for run in runs] == [at(10), at(30), at(50)]


class TestFirstQueued:
    def test_a_request_enqueued_again_under_its_id_keeps_its_first_instant(self):
        rows = [queued('t1', 'mr-1', at(5)), queued('t2', 'mr-2', at(7)), queued('t1', 'mr-1', at(0))]

        assert first_queued(rows) == {'mr-1': at(0), 'mr-2': at(7)}

    def test_a_row_that_names_no_request_is_skipped(self):
        row = queued('t1', 'mr-1', at(0))
        del row['data']['request_id']

        assert first_queued([row]) == {}
