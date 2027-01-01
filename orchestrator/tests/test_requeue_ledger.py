"""The requeue ledger: lane resolution, record, transient backoff, cap report and the counts kept in the task row."""

from __future__ import annotations

import logging

import pytest
from shared.agent_failure import classify_agent_failure
from shared.cli_result import AgentResult
from shared.task_metadata_wire import MetadataMode
from shared.task_read import TaskFound, TaskRead, TaskReadFailed

from orchestrator import requeue_ledger
from orchestrator.requeue_cause import RequeueCause
from orchestrator.requeue_ledger import (
    RequeueCounts,
    RequeueLane,
    RequeueRecord,
    RequeueTally,
    ServerErrorRequeues,
    render_retry_cap_report,
    transient_api_error_status,
    transient_requeue_cooldown,
)
from orchestrator.task_write import MetadataWriteFailed

# Contract C3 defaults, and the closed-form envelope they produce.  Every
# assertion below is exact arithmetic — no numeric tolerance guesswork.
BASE = 30.0
CAP = 900.0
# n:                       1     2      3      4      5      6
ENVELOPES = [30.0, 60.0, 120.0, 240.0, 480.0, 900.0]


def _record(
    lane: RequeueLane, server_error_status: int | None = None, *, detail: str = 'd',
) -> RequeueRecord:
    return RequeueRecord(
        attempt=1, phase='plan', reason='r', detail=detail, run_id='r',
        cost_usd=0.0, timestamp=0.0,
        requeue_cause=RequeueCause.UNCLASSIFIED,
        lane=lane, server_error_status=server_error_status,
    )


class TestTransientApiErrorStatus:
    @pytest.mark.parametrize(('reason', 'status'), [
        ('Planning failed: agent API error: HTTP 529', 529),
        ('agent API error: HTTP 500', 500),
        ('agent API error: HTTP 503', 503),
        ('agent API error: HTTP 599', 599),
    ])
    def test_marker_status_for_5xx(self, reason: str, status: int):
        assert transient_api_error_status(reason) == status

    @pytest.mark.parametrize('reason', [
        'agent API error: HTTP 400',
        'agent API error: HTTP 401',
        'agent API error: HTTP 429',
        'architect returned empty output',
        None,
        '',
    ])
    def test_none_for_non_transient(self, reason: str | None):
        assert transient_api_error_status(reason) is None

    def test_producer_classifier_contract(self):
        """Pin the cross-module marker: classify_agent_failure(HTTP 529) resolves to 529."""
        failure = classify_agent_failure(AgentResult(success=False, output='', api_error_status=529))
        assert transient_api_error_status(f'Planning failed: {failure.summary}') == 529

    @pytest.mark.parametrize('status', [500, 503, 529, 599])
    def test_field_alone_routes_transient(self, status: int):
        """The reason carries NO ``agent API error: HTTP <n>`` marker, so the
        regex CANNOT be what routes this — only the structured field can."""
        assert transient_api_error_status(
            'implementer produced zero output', api_error_status=status,
        ) == status

    @pytest.mark.parametrize('status', [400, 401, 404, 429, None])
    def test_non_5xx_field_with_marker_free_reason_is_none(self, status: int | None):
        """4xx keeps its carve-outs (429's deliberate non-transient policy
        included), and a ``None`` field is never evidence — the absence of a
        structured status is not a server error."""
        assert transient_api_error_status(
            'implementer produced zero output', api_error_status=status,
        ) is None

    def test_legacy_marker_only_still_routes(self):
        """A reason that carries the marker without the field still routes transient."""
        assert transient_api_error_status('Planning failed: agent API error: HTTP 503') == 503

    def test_inv5_single_source_5xx_predicate(self, monkeypatch: pytest.MonkeyPatch):
        """INV-5 BEHAVIOURALLY: the resolver must DELEGATE the band decision to
        ``shared/src/shared/cli_result.py::is_server_error_status`` rather than
        re-encode ``500 <= n <= 599`` inline.

        Redefining the canonical band to "only 418 is a server error" must
        flip BOTH routes.  A hand-rolled inline comparison would ignore the
        substitution and keep answering on the real band, so this fails for
        exactly the regression it names — unlike a module-attribute identity
        assertion, which an inline re-encode would happily pass.
        """
        monkeypatch.setattr(requeue_ledger, 'is_server_error_status', lambda s: s == 418)

        assert transient_api_error_status('x', api_error_status=418) == 418
        assert transient_api_error_status('x', api_error_status=500) is None
        assert transient_api_error_status('agent API error: HTTP 418') == 418
        assert transient_api_error_status('agent API error: HTTP 500') is None

    # --- Conflicting evidence: POSITIVE-ONLY field, OR semantics ----------
    # The field is checked FIRST but can only ever say "transient" — a
    # non-5xx/None status is "no evidence", not an authoritative None.  Pin
    # the disagreement both ways so the chosen rule cannot drift silently.

    def test_non_5xx_field_does_not_veto_legacy_marker(self):
        """field=400 + a ``HTTP 503`` marker resolves 503: route 1 falls
        THROUGH on non-5xx rather than vetoing route 2."""
        assert transient_api_error_status(
            'Planning failed: agent API error: HTTP 503', api_error_status=400,
        ) == 503

    def test_5xx_field_wins_without_any_marker(self):
        """field=503 + a marker-free reason resolves 503: route 1 needs no
        cooperation from the prose."""
        assert transient_api_error_status(
            'implementer produced zero output', api_error_status=503,
        ) == 503


class TestTransientRequeueCooldownFormula:
    """The pure ``transient_requeue_cooldown`` helper (no Scheduler involved)."""

    @pytest.mark.parametrize('n,expected', list(enumerate(ENVELOPES, start=1)))
    def test_envelope_is_exact_doubling_then_clamps(self, n, expected):
        """envelope(n) = min(base * 2**(n-1), cap), exactly.

        n=6 is the clamp boundary: 30 * 2**5 = 960 > 900, so it pins at the
        cap rather than overshooting.
        """
        _armed, envelope = transient_requeue_cooldown(
            n, base_secs=BASE, cap_secs=CAP, rng=lambda lo, hi: hi,
        )
        assert envelope == expected

    @pytest.mark.parametrize('n', [7, 8, 20, 5000])
    def test_envelope_stays_pinned_at_cap_beyond_the_clamp(self, n):
        """Past the clamp the schedule is monotone and capped — never unbounded."""
        _armed, envelope = transient_requeue_cooldown(
            n, base_secs=BASE, cap_secs=CAP, rng=lambda lo, hi: hi,
        )
        assert envelope == CAP

    @pytest.mark.parametrize('n', [1, 2, 3, 4, 5])
    def test_lower_jitter_edge_is_exactly_half_the_envelope(self, n):
        """The jitter FLOOR is envelope/2 — 15.0s at n=1, never 0."""
        armed, envelope = transient_requeue_cooldown(
            n, base_secs=BASE, cap_secs=CAP, rng=lambda lo, hi: lo,
        )
        assert armed == envelope / 2
        assert armed == ENVELOPES[n - 1] / 2

    @pytest.mark.parametrize('n', [1, 2, 3, 4, 5])
    def test_upper_jitter_edge_is_exactly_the_envelope(self, n):
        armed, envelope = transient_requeue_cooldown(
            n, base_secs=BASE, cap_secs=CAP, rng=lambda lo, hi: hi,
        )
        assert armed == envelope
        assert armed == ENVELOPES[n - 1]

    def test_jitter_floor_at_n1_is_fifteen_seconds(self):
        """Pinned explicitly: the shortest cooldown this can ever arm is 15s.

        The capability manifest states the floor; a regression that dropped
        the ``/2`` (drawing from ``[0, envelope]``) would reintroduce
        near-zero cooldowns — the exact tight-loop pathology this task exists
        to remove — while still passing every envelope assertion above.
        """
        armed, envelope = transient_requeue_cooldown(
            1, base_secs=BASE, cap_secs=CAP, rng=lambda lo, hi: lo,
        )
        assert (armed, envelope) == (15.0, 30.0)

    def test_rng_is_called_with_equal_jitter_bounds(self):
        """The draw interval is exactly ``(envelope/2, envelope)`` — equal jitter."""
        calls: list[tuple[float, float]] = []

        def _recording(lo: float, hi: float) -> float:
            calls.append((lo, hi))
            return hi

        transient_requeue_cooldown(3, base_secs=BASE, cap_secs=CAP, rng=_recording)
        assert calls == [(60.0, 120.0)]

    def test_default_rng_draws_live_values_inside_the_envelope(self):
        """``rng=None`` falls back to ``random.uniform`` and jitter is real.

        200 draws at n=2 must all land in [30, 60] (the envelope contract),
        and produce more than one distinct value (the jitter is live, not a
        constant that happens to sit inside the band).
        """
        draws = [
            transient_requeue_cooldown(2, base_secs=BASE, cap_secs=CAP)[0]
            for _ in range(200)
        ]
        assert all(30.0 <= d <= 60.0 for d in draws), (
            f'draw outside the n=2 envelope [30, 60]: {sorted(draws)[:5]}...'
        )
        assert len(set(draws)) > 1, 'rng default is not producing jittered values'

    @pytest.mark.parametrize('n', [0, -3])
    def test_degenerate_n_clamps_to_the_first_envelope(self, n):
        """n<1 must clamp to n=1 — never a zero or negative cooldown.

        A caller can only reach here with a post-increment count (>=1), but
        an arithmetic slip upstream must degrade to the *safe* end (a full
        base cooldown), not to a hot loop.
        """
        armed, envelope = transient_requeue_cooldown(
            n, base_secs=BASE, cap_secs=CAP, rng=lambda lo, hi: hi,
        )
        assert envelope == 30.0
        assert armed == 30.0

    def test_base_above_cap_yields_the_cap(self):
        """A mis-config (base > cap) resolves to the cap, not to base."""
        armed, envelope = transient_requeue_cooldown(
            1, base_secs=100.0, cap_secs=20.0, rng=lambda lo, hi: hi,
        )
        assert envelope == 20.0
        assert armed == 20.0


class TestRequeueRecord:
    @pytest.mark.parametrize(
        ('lane', 'server_error_status', 'named'),
        [
            pytest.param(RequeueLane.TRANSIENT, None, 'TRANSIENT', id='transient_without_status'),
            pytest.param(RequeueLane.GENUINE, 529, '529', id='genuine_with_status'),
        ],
    )
    def test_lane_contradicting_its_status_is_refused(
        self, lane: RequeueLane, server_error_status: int | None, named: str,
    ):
        with pytest.raises(ValueError, match=named):
            _record(lane, server_error_status)


class TestServerErrorRequeues:
    def test_none_without_a_transient_record(self):
        history = [_record(RequeueLane.GENUINE), _record(RequeueLane.NON_COUNTING, 529)]
        assert ServerErrorRequeues.from_history(history) is None

    def test_summarises_the_transient_records(self):
        outage = ServerErrorRequeues.from_history([
            _record(RequeueLane.TRANSIENT, 529),
            _record(RequeueLane.TRANSIENT, 503),
            _record(RequeueLane.TRANSIENT, 529, detail='API Error:\n  529\noverloaded'),
            _record(RequeueLane.GENUINE, detail='verify failed'),
        ])
        assert outage is not None
        assert outage.distribution() == 'HTTP 529 x2, HTTP 503 x1'
        assert outage.event_statuses() == {'529': 2, '503': 1}
        assert outage.last_error_tail() == 'API Error: 529 overloaded'


class TestRenderRetryCapReport:
    def _report(self, history: list[RequeueRecord], *, earlier_attempts: int = 0) -> list[str]:
        return render_retry_cap_report(
            task_id='t1', run_id='run-1', cap=3, history=history, cost_usd=0.0,
            outage=ServerErrorRequeues.from_history(history), earlier_attempts=earlier_attempts,
        ).splitlines()

    def test_empty_history(self):
        lines = self._report([])
        assert '_No attempts recorded._' in lines
        assert not any('Provider outage' in line for line in lines)

    def test_transient_attempt_names_its_lane_and_the_outage(self):
        lines = self._report([_record(RequeueLane.TRANSIENT, 529)])
        assert '- **Lane:** transient (HTTP 529)' in lines
        assert '- **Provider outage:** HTTP 529 x1' in lines

    def test_attempts_from_before_a_restart_are_counted_beside_the_recorded_ones(self):
        lines = self._report([_record(RequeueLane.GENUINE)], earlier_attempts=4)
        recorded = lines.index('- **Attempts recorded:** 1')
        assert lines[recorded + 1] == '- **Counted before a restart, not listed:** 4'

    def test_a_history_that_lists_every_attempt_names_no_earlier_ones(self):
        lines = self._report([_record(RequeueLane.GENUINE)])
        assert not any('before a restart' in line for line in lines)


class TestRequeueCounts:
    def test_from_metadata_reads_both_counts(self):
        metadata = {'retry_ledger': {'genuine_requeue_count': 4, 'transient_requeue_count': 2}}
        assert RequeueCounts.from_metadata(metadata) == RequeueCounts(genuine=4, transient=2)

    def test_from_metadata_is_zero_without_a_ledger(self):
        assert RequeueCounts.from_metadata({'files': ['a.py']}) == RequeueCounts()

    @pytest.mark.parametrize(('lane', 'expected'), [
        (RequeueLane.GENUINE, RequeueCounts(genuine=4, transient=2)),
        (RequeueLane.TRANSIENT, RequeueCounts(genuine=3, transient=3)),
        (RequeueLane.NON_COUNTING, RequeueCounts(genuine=3, transient=2)),
    ])
    def test_after_adds_one_to_the_lane_s_own_count(self, lane: RequeueLane, expected: RequeueCounts):
        assert RequeueCounts(genuine=3, transient=2).after(lane) == expected

    def test_metadata_patch_keeps_the_ledger_s_other_keys(self):
        metadata = {
            'files': ['a.py'],
            'retry_ledger': {
                'total_no_plan_failures': 1, 'genuine_requeue_count': 1, 'x_new_counter': 3,
            },
        }
        assert RequeueCounts(genuine=2, transient=5).metadata_patch(metadata) == {
            'retry_ledger': {
                'total_no_plan_failures': 1, 'x_new_counter': 3,
                'genuine_requeue_count': 2, 'transient_requeue_count': 5,
            },
        }

    def test_metadata_patch_starts_a_ledger_the_row_lacks(self):
        assert RequeueCounts(genuine=1).metadata_patch({}) == {
            'retry_ledger': {'genuine_requeue_count': 1, 'transient_requeue_count': 0},
        }

    @pytest.mark.parametrize(('counts', 'metadata'), [
        pytest.param(
            RequeueCounts(genuine=2), {'retry_ledger': {'genuine_requeue_count': 2}}, id='same-counts',
        ),
        pytest.param(RequeueCounts(), {}, id='zero-without-a-ledger'),
    ])
    def test_metadata_patch_is_empty_when_the_row_already_holds_the_counts(
        self, counts: RequeueCounts, metadata: dict,
    ):
        assert counts.metadata_patch(metadata) == {}


class _TaskRow:
    """One task's metadata behind the tally's read and write ports; either can be made to fail."""

    def __init__(self, metadata: dict | None = None) -> None:
        self.metadata = metadata or {}
        self.writes: list[tuple[dict, MetadataMode]] = []
        self.readable = True
        self.refuses_writes = False

    async def read_task(self, task_id: str) -> TaskRead:
        if not self.readable:
            return TaskReadFailed('fused-memory is down')
        return TaskFound({'id': task_id, 'metadata': self.metadata})

    async def update_task(
        self, task_id: str, metadata: dict, /, *, metadata_mode: MetadataMode,
    ) -> None:
        if self.refuses_writes:
            raise MetadataWriteFailed.unreachable(task_id, ConnectionError('fused-memory is down'))
        self.writes.append((metadata, metadata_mode))
        self.metadata = {**self.metadata, **metadata}

    def tally(self) -> RequeueTally:
        return RequeueTally(read_task=self.read_task, write_metadata=self.update_task)

    def stored(self) -> RequeueCounts:
        return RequeueCounts.from_metadata(self.metadata)


def _ledger(genuine: int = 0, transient: int = 0) -> dict:
    return {'retry_ledger': {
        'genuine_requeue_count': genuine, 'transient_requeue_count': transient,
    }}


class TestRequeueTallyCounts:
    def test_an_unknown_task_has_no_counts(self):
        assert _TaskRow().tally().of('1') == RequeueCounts()

    def test_count_returns_the_new_totals(self):
        tally = _TaskRow().tally()
        assert tally.count('1', RequeueLane.GENUINE) == RequeueCounts(genuine=1)
        assert tally.count('1', RequeueLane.TRANSIENT) == RequeueCounts(genuine=1, transient=1)
        assert tally.count('1', RequeueLane.NON_COUNTING) == RequeueCounts(genuine=1, transient=1)
        assert tally.of('1') == RequeueCounts(genuine=1, transient=1)
        assert tally.of('2') == RequeueCounts()

    def test_seed_takes_the_row_s_counts_for_a_task_it_does_not_know(self):
        tally = _TaskRow().tally()
        tally.seed('1', _ledger(genuine=4, transient=2))
        assert tally.of('1') == RequeueCounts(genuine=4, transient=2)
        assert tally.count('1', RequeueLane.GENUINE) == RequeueCounts(genuine=5, transient=2)

    def test_a_second_seed_changes_nothing(self):
        tally = _TaskRow().tally()
        tally.seed('1', _ledger(genuine=4))
        tally.seed('1', _ledger(genuine=9))
        assert tally.of('1') == RequeueCounts(genuine=4)

    def test_a_seed_after_count_changes_nothing(self):
        tally = _TaskRow().tally()
        tally.count('1', RequeueLane.GENUINE)
        tally.seed('1', _ledger(genuine=9))
        assert tally.of('1') == RequeueCounts(genuine=1)

    def test_a_seed_after_reset_changes_nothing(self):
        tally = _TaskRow().tally()
        tally.reset('1')
        tally.seed('1', _ledger(genuine=9))
        assert tally.of('1') == RequeueCounts()


@pytest.mark.asyncio
class TestRequeueTallySave:
    async def test_save_merges_the_totals_into_the_row(self):
        row = _TaskRow({'files': ['a.py']})
        tally = row.tally()
        tally.count('1', RequeueLane.GENUINE)
        tally.count('1', RequeueLane.TRANSIENT)

        await tally.save('1')

        assert row.writes == [(_ledger(genuine=1, transient=1), 'merge')]
        assert row.metadata['files'] == ['a.py']

    async def test_save_after_reset_writes_zeros(self):
        row = _TaskRow(_ledger(genuine=4, transient=2))
        tally = row.tally()
        tally.reset('1')

        await tally.save('1')

        assert row.metadata == _ledger()

    async def test_save_writes_nothing_when_the_row_already_agrees(self):
        row = _TaskRow(_ledger(genuine=4))
        tally = row.tally()
        tally.seed('1', row.metadata)

        await tally.save('1')

        assert row.writes == []

    async def test_an_unreadable_row_is_not_written(self, caplog: pytest.LogCaptureFixture):
        row = _TaskRow()
        row.readable = False
        tally = row.tally()
        tally.count('17', RequeueLane.GENUINE)

        with caplog.at_level(logging.WARNING, logger=requeue_ledger.__name__):
            await tally.save('17')

        assert row.writes == []
        [record] = caplog.records
        assert 'Task 17' in record.getMessage()

    async def test_a_refused_write_is_repaired_by_the_next_save(
        self, caplog: pytest.LogCaptureFixture,
    ):
        row = _TaskRow()
        row.refuses_writes = True
        tally = row.tally()
        tally.count('17', RequeueLane.GENUINE)

        with caplog.at_level(logging.WARNING, logger=requeue_ledger.__name__):
            await tally.save('17')

        [record] = caplog.records
        assert 'Task 17' in record.getMessage()

        row.refuses_writes = False
        tally.count('17', RequeueLane.GENUINE)
        await tally.save('17')
        assert row.stored() == RequeueCounts(genuine=2)
