"""The stateless requeue ledger: lane resolution, record, transient backoff and cap report."""

from __future__ import annotations

import pytest
from shared.agent_failure import classify_agent_failure
from shared.cli_result import AgentResult

from orchestrator import requeue_ledger
from orchestrator.requeue_cause import RequeueCause
from orchestrator.requeue_ledger import (
    RequeueLane,
    RequeueRecord,
    ServerErrorRequeues,
    render_retry_cap_report,
    transient_api_error_status,
    transient_requeue_cooldown,
)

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
    def _report(self, history: list[RequeueRecord]) -> list[str]:
        return render_retry_cap_report(
            task_id='t1', run_id='run-1', cap=3, history=history, cost_usd=0.0,
            outage=ServerErrorRequeues.from_history(history),
        ).splitlines()

    def test_empty_history(self):
        lines = self._report([])
        assert '_No attempts recorded._' in lines
        assert not any('Provider outage' in line for line in lines)

    def test_transient_attempt_names_its_lane_and_the_outage(self):
        lines = self._report([_record(RequeueLane.TRANSIENT, 529)])
        assert '- **Lane:** transient (HTTP 529)' in lines
        assert '- **Provider outage:** HTTP 529 x1' in lines
