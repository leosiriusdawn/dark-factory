"""Tests for the DeployState typed schema (task 2239, PRD §5.2 DS-1..4).

Step-1 covers DeployPhase's StrEnum vocabulary and DeployState's
from_metadata∘to_metadata round-trip identity (DS-1/DS-3), imported
directly from shared.deploy_state (the shared-visible home — see that
module's docstring for why). Later steps in this file add the deploy_state
slice through parse_metadata (observable 3), the orchestrator-only _LEGAL
transition table, and DS-2's enforce_transition.
"""

from __future__ import annotations

import enum
import json

import pytest
from shared.deploy_state import DeployPhase, DeployState, VerifyBaseline
from shared.task_metadata import DoneProvenance, parse_metadata

from orchestrator.deploy_state import (
    _LEGAL,
    SCHEDULED_DEPLOY_PROVENANCE_KIND,
    IllegalDeployTransition,
    awaits_scheduled_restart,
    enforce_transition,
    is_legal_transition,
)


class TestDeployPhase:
    def test_is_str_enum(self) -> None:
        assert issubclass(DeployPhase, enum.StrEnum)

    def test_members_have_exact_lowercase_values(self) -> None:
        assert DeployPhase.SCHEDULED == 'scheduled'
        assert DeployPhase.RAN == 'ran'
        assert DeployPhase.VERIFIED == 'verified'
        assert DeployPhase.FAILED == 'failed'
        assert DeployPhase.ESCALATED == 'escalated'
        assert DeployPhase.DONE == 'done'


class TestDeployStateRoundTrip:
    def _make(self) -> DeployState:
        return DeployState(
            phase=DeployPhase.RAN,
            verify_baseline=VerifyBaseline(
                active_enter_timestamp_monotonic=123456789,
                main_pid=4242,
            ),
            ran_at='2026-07-07T00:00:00+00:00',
        )

    def test_from_metadata_of_to_metadata_is_identity(self) -> None:
        ds = self._make()
        assert DeployState.from_metadata(ds.to_metadata()) == ds

    def test_full_json_round_trip_preserves_int_baseline(self) -> None:
        ds = self._make()
        blob = json.loads(json.dumps(ds.to_metadata()))
        assert DeployState.from_metadata(blob) == ds

    def test_from_metadata_absent_slice_is_none(self) -> None:
        assert DeployState.from_metadata({}) is None
        assert DeployState.from_metadata({'other': 1}) is None


class TestDeployStateSlice:
    """Observable 3: the deploy_state slice through parse_metadata; its SLICES row is pinned in shared/tests/test_task_metadata.py."""

    def test_parse_metadata_write_emits_no_warnings_for_deploy_state_slice(self) -> None:
        model, warnings = parse_metadata(
            {'deploy_state': {'phase': 'scheduled'}}, direction='write'
        )
        assert warnings == []
        assert isinstance(model.deploy_state, DeployState)  # type: ignore[attr-defined]
        assert model.deploy_state.phase == DeployPhase.SCHEDULED  # type: ignore[attr-defined]

    # Since task 4142 the two malformed shapes are classified apart. The
    # SLICES row declares dict: a LIST value is a
    # declared-shape violation caught before dispatch (`wrong_cardinality`),
    # while every other non-mapping value (str, int, …) stays on the untouched
    # splat -> TypeError -> `invalid_submodel` path. Both keep the same
    # warn-never-raise-under-read / retain-raw policy.
    def test_parse_metadata_list_deploy_state_slice_yields_one_warning(self) -> None:
        _model, warnings = parse_metadata({'deploy_state': [1, 2]}, direction='read')
        assert len(warnings) == 1
        assert warnings[0].field == 'deploy_state'
        assert warnings[0].code == 'wrong_cardinality'

    def test_parse_metadata_scalar_deploy_state_slice_yields_one_warning(self) -> None:
        _model, warnings = parse_metadata({'deploy_state': 'x'}, direction='read')
        assert len(warnings) == 1
        assert warnings[0].field == 'deploy_state'
        assert warnings[0].code == 'invalid_submodel'


class TestLegalTransitionTable:
    """_LEGAL + is_legal_transition (orchestrator-domain state machine).

    Pins only unambiguous edges (PRD §5.2 chart: scheduled→ran→
    {verified|failed|escalated}→done) — see design decision on why the
    exact set of middle transition edges is left to ζ coordination.
    """

    def test_legal_forward_edges_are_true(self) -> None:
        assert _LEGAL[(DeployPhase.SCHEDULED, DeployPhase.RAN)] is True
        assert _LEGAL[(DeployPhase.RAN, DeployPhase.VERIFIED)] is True
        assert _LEGAL[(DeployPhase.RAN, DeployPhase.FAILED)] is True
        assert _LEGAL[(DeployPhase.RAN, DeployPhase.ESCALATED)] is True
        assert _LEGAL[(DeployPhase.VERIFIED, DeployPhase.DONE)] is True
        assert _LEGAL[(DeployPhase.ESCALATED, DeployPhase.DONE)] is True

    def test_illegal_edges_are_false(self) -> None:
        # PRD D2: cannot write done directly from scheduled.
        assert is_legal_transition(DeployPhase.SCHEDULED, DeployPhase.DONE) is False
        # done is terminal.
        assert is_legal_transition(DeployPhase.DONE, DeployPhase.SCHEDULED) is False
        # no backward transition.
        assert is_legal_transition(DeployPhase.VERIFIED, DeployPhase.SCHEDULED) is False
        # no self-loop.
        assert is_legal_transition(DeployPhase.RAN, DeployPhase.RAN) is False

    def test_new_middle_edges_for_self_restart_are_legal(self) -> None:
        """ζ finalizes the middle edges: the self-restart path adds exactly
        two — ran→scheduled (detached restart registered) and
        scheduled→escalated (act-then-ask self-restart gate)."""
        assert _LEGAL[(DeployPhase.RAN, DeployPhase.SCHEDULED)] is True
        assert _LEGAL[(DeployPhase.SCHEDULED, DeployPhase.ESCALATED)] is True

    def test_new_middle_edges_do_not_disturb_pinned_illegal_edges(self) -> None:
        """The two new ζ edges must not make a pinned-illegal edge legal."""
        assert is_legal_transition(DeployPhase.SCHEDULED, DeployPhase.DONE) is False
        assert is_legal_transition(DeployPhase.DONE, DeployPhase.SCHEDULED) is False
        assert is_legal_transition(DeployPhase.VERIFIED, DeployPhase.SCHEDULED) is False
        assert is_legal_transition(DeployPhase.RAN, DeployPhase.RAN) is False

    def test_settler_edges_from_scheduled_are_legal(self) -> None:
        """The scheduled-deploy settler observes the restart land (verified)
        or the transient fail at fire time (failed)."""
        assert is_legal_transition(DeployPhase.SCHEDULED, DeployPhase.VERIFIED) is True
        assert is_legal_transition(DeployPhase.SCHEDULED, DeployPhase.FAILED) is True

    def test_legal_table_shape_and_default_false_fallback(self) -> None:
        assert isinstance(_LEGAL, dict)
        for (old, new), legal in _LEGAL.items():
            assert isinstance(old, DeployPhase)
            assert isinstance(new, DeployPhase)
            assert isinstance(legal, bool)
        # A pair absent from the table falls back to False rather than KeyError.
        assert (DeployPhase.SCHEDULED, DeployPhase.DONE) not in _LEGAL
        assert is_legal_transition(DeployPhase.SCHEDULED, DeployPhase.DONE) is False


def _scheduled(phase: object = 'scheduled', **overrides: object) -> dict:
    metadata: dict = {
        'done_provenance': {
            'kind': 'deterministic-deploy-scheduled',
            'unit': 'orchestrator-dark-factory.service',
            'transient_unit': 'orch-redeploy-restart-7238.service',
            'fire_delay_secs': 60,
        },
        'deploy_state': {'phase': phase},
    }
    metadata.update(overrides)
    return metadata


def _without(metadata: dict, key: str) -> dict:
    return {k: v for k, v in metadata.items() if k != key}


class TestAwaitsScheduledRestart:
    """A done scheduled self-deploy holds its dependents until the restart lands."""

    @pytest.mark.parametrize(
        ('metadata', 'held'),
        [
            pytest.param(_scheduled('scheduled'), True, id='scheduled-holds'),
            pytest.param(_scheduled('failed'), True, id='failed-holds'),
            pytest.param(_scheduled('escalated'), True, id='escalated-holds'),
            pytest.param(_scheduled('verified'), False, id='verified-releases'),
            pytest.param(_scheduled('done'), False, id='done-releases'),
            pytest.param(
                _scheduled('scheduled', done_provenance={'kind': 'deterministic-deploy'}),
                False,
                id='non-scheduled-provenance',
            ),
            pytest.param(_without(_scheduled(), 'done_provenance'), False, id='no-provenance'),
            pytest.param(_without(_scheduled(), 'deploy_state'), False, id='pre-ds1-legacy'),
            pytest.param(_scheduled(deploy_state='scheduled'), True, id='non-dict-slice-holds'),
            pytest.param(_scheduled('bogus'), True, id='invalid-phase-holds'),
            pytest.param(None, False, id='none-metadata'),
            pytest.param([], False, id='list-metadata'),
        ],
    )
    def test_hold_table(self, metadata: object, held: bool) -> None:
        assert awaits_scheduled_restart(metadata) is held

    def test_scheduled_provenance_kind_is_in_the_shared_vocabulary(self) -> None:
        provenance = DoneProvenance(kind=SCHEDULED_DEPLOY_PROVENANCE_KIND)
        assert provenance.kind == SCHEDULED_DEPLOY_PROVENANCE_KIND


class TestEnforceTransition:
    """DS-2: enforce_transition raises + files a loud escalation, never silent."""

    def test_legal_edge_returns_none_and_does_not_call_sink(self) -> None:
        calls = []
        sink = lambda task_id, old, new: calls.append((task_id, old, new))  # noqa: E731

        result = enforce_transition(
            DeployPhase.SCHEDULED, DeployPhase.RAN, task_id='t1', escalation_sink=sink
        )

        assert result is None
        assert calls == []

    def test_illegal_edge_raises_and_files_escalation_before_raising(self) -> None:
        calls = []
        sink = lambda task_id, old, new: calls.append((task_id, old, new))  # noqa: E731

        with pytest.raises(IllegalDeployTransition):
            enforce_transition(
                DeployPhase.SCHEDULED, DeployPhase.DONE, task_id='t1', escalation_sink=sink
            )

        assert calls == [('t1', DeployPhase.SCHEDULED, DeployPhase.DONE)]

    def test_initial_set_from_none_returns_none_and_does_not_call_sink(self) -> None:
        calls = []
        sink = lambda task_id, old, new: calls.append((task_id, old, new))  # noqa: E731

        result = enforce_transition(None, DeployPhase.SCHEDULED, task_id='t1', escalation_sink=sink)

        assert result is None
        assert calls == []

    def test_sink_raising_still_raises_illegal_transition_with_sink_as_context(self) -> None:
        """The ``finally: raise`` is load-bearing: a sink that itself raises must not

        change the observed error type. The sink is still invoked (and observed via
        ``calls`` before the raise), and its exception is preserved as
        ``__context__`` via Python's implicit chaining rather than swallowed.
        """
        calls = []

        def failing_sink(task_id: str, old: DeployPhase, new: DeployPhase) -> None:
            calls.append((task_id, old, new))
            raise RuntimeError('delivery failed')

        with pytest.raises(IllegalDeployTransition) as excinfo:
            enforce_transition(
                DeployPhase.SCHEDULED, DeployPhase.DONE, task_id='t1', escalation_sink=failing_sink
            )

        assert calls == [('t1', DeployPhase.SCHEDULED, DeployPhase.DONE)]
        assert isinstance(excinfo.value.__context__, RuntimeError)
        assert str(excinfo.value.__context__) == 'delivery failed'
