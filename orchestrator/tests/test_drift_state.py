"""The persisted record of the owed drift check (task 11001).

``DriftCheckState`` counts landings, owes at most one check, and carries the
commit sampled for it with each leg's recorded verdict. ``DriftStateStore``
persists it across restarts and never fails a load.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from orchestrator.drift_conclusion import DriftLeg
from orchestrator.merge_lane.drift_state import DriftCheckState, DriftSample, DriftStateStore
from orchestrator.verify import VerifyResult

_PASS = VerifyResult(
    passed=True, test_output='', lint_output='', type_output='', summary='laptop passed',
)
_KILLED_RED = VerifyResult(
    passed=False,
    test_output='tests/test_x.py::test_y FAILED',
    lint_output='',
    type_output='',
    summary='killed',
    category='infra_kill',
    incomplete_causes=['killed'],
    failing_test_ids=['tests/test_x.py::test_y'],
)


def _sample(*, remote: VerifyResult | None = None, local: VerifyResult | None = None) -> DriftSample:
    return DriftSample(
        merge_sha='abc123',
        task_id='42',
        request_id='req-42',
        first_host='laptop',
        local=local,
        remote=remote,
    )


def _owed(*, land_count: int = 3, sample: DriftSample | None = None) -> DriftCheckState:
    return DriftCheckState(land_count=land_count, owed=True, sample=sample)


class TestCadence:
    def test_a_check_is_owed_only_at_a_cadence_multiple(self) -> None:
        state = DriftCheckState()
        owed_after = []
        for _ in range(3):
            state = state.after_land(every_n=3)
            owed_after.append(state.owed)
        assert owed_after == [False, False, True]
        assert state.land_count == 3

    def test_a_due_tick_while_owed_and_unsampled_owes_nothing_more(self) -> None:
        state = _owed(land_count=3)
        for _ in range(3):
            state = state.after_land(every_n=3)
        assert state == DriftCheckState(land_count=6, owed=True, sample=None, owed_landings=3)

    def test_a_due_tick_while_sampled_keeps_the_sample(self) -> None:
        sample = _sample(remote=_PASS)
        state = _owed(land_count=3, sample=sample)
        for _ in range(3):
            state = state.after_land(every_n=3)
        assert state == DriftCheckState(land_count=6, owed=True, sample=sample, owed_landings=3)

    def test_a_non_positive_cadence_is_refused(self) -> None:
        with pytest.raises(ValueError, match='every_n'):
            DriftCheckState().after_land(every_n=0)


class TestOwedLandings:
    def test_each_landing_past_the_one_that_owed_the_check_counts(self) -> None:
        state = DriftCheckState()
        counted = []
        for _ in range(6):
            state = state.after_land(every_n=3)
            counted.append(state.owed_landings)
        assert counted == [0, 0, 0, 1, 2, 3]
        assert state.owed is True

    def test_concluded_resets_the_count(self) -> None:
        state = DriftCheckState(land_count=9, owed=True, owed_landings=4, sample=_sample(remote=_PASS))
        assert state.concluded().owed_landings == 0

    def test_resampled_keeps_the_count(self) -> None:
        state = DriftCheckState(land_count=9, owed=True, owed_landings=4, sample=_sample(remote=_PASS))
        assert state.resampled().owed_landings == 4

    @pytest.mark.parametrize(('owed_landings', 'starved'), [
        (0, False), (1, False), (2, True), (3, False), (4, True),
    ])
    def test_starved_at_each_whole_cadence_owed(self, owed_landings: int, starved: bool) -> None:
        state = DriftCheckState(land_count=9, owed=True, owed_landings=owed_landings)
        assert state.starved(every_n=2) is starved

    def test_a_negative_count_is_refused(self) -> None:
        with pytest.raises(ValueError, match='never negative'):
            DriftCheckState(land_count=9, owed=True, owed_landings=-1)

    def test_a_count_on_a_check_not_owed_is_refused(self) -> None:
        with pytest.raises(ValueError, match='only an owed check counts owed landings'):
            DriftCheckState(land_count=9, owed=False, owed_landings=1)


class TestRemoteLegMove:
    def test_a_fresh_sample_runs_its_remote_leg_on_its_first_host(self) -> None:
        assert _sample().remote_host == 'laptop'
        assert _sample().remote_moved_to is None

    def test_remote_moved_names_the_new_host_and_keeps_the_first(self) -> None:
        original = _sample()
        moved = original.remote_moved('desktop')
        assert (moved.remote_moved_to, moved.remote_host, moved.first_host) == ('desktop', 'desktop', 'laptop')
        assert original == _sample()

    def test_moving_again_before_the_leg_is_recorded_replaces_the_target(self) -> None:
        assert _sample().remote_moved('a').remote_moved('b').remote_host == 'b'

    def test_a_recorded_remote_leg_does_not_move(self) -> None:
        with pytest.raises(ValueError, match='only an owed remote leg moves host'):
            _sample(remote=_PASS).remote_moved('desktop')

    def test_an_empty_move_target_is_refused(self) -> None:
        with pytest.raises(ValueError, match='invariant'):
            DriftSample(
                merge_sha='abc123', task_id='42', request_id='req-42', first_host='laptop',
                remote_moved_to='',
            )

    def test_with_remote_moved_moves_the_persisted_samples_remote_leg(self) -> None:
        original = DriftCheckState(land_count=5, owed=True, owed_landings=2, sample=_sample(local=_PASS))
        moved = original.with_remote_moved('desktop')
        assert moved == DriftCheckState(
            land_count=5, owed=True, owed_landings=2, sample=_sample(local=_PASS).remote_moved('desktop'),
        )
        assert original.sample == _sample(local=_PASS)

    def test_with_remote_moved_on_an_unsampled_state_is_refused(self) -> None:
        with pytest.raises(ValueError, match='no sample'):
            _owed().with_remote_moved('desktop')

    def test_a_recorded_leg_after_a_move_keeps_the_host_it_ran_on(self) -> None:
        state = _owed(sample=_sample()).with_remote_moved('desktop')
        recorded = state.with_leg(DriftLeg.REMOTE, _PASS)
        assert recorded.sample is not None
        assert (recorded.sample.remote, recorded.sample.remote_host) == (_PASS, 'desktop')


class TestTransitions:
    def test_with_sample_records_it_on_an_owed_check(self) -> None:
        sample = _sample(remote=_PASS)
        original = _owed()
        sampled = original.with_sample(sample)
        assert sampled == DriftCheckState(land_count=3, owed=True, sample=sample)
        assert original == _owed()

    def test_with_leg_fills_a_pending_leg(self) -> None:
        original = _owed(sample=_sample(remote=_PASS))
        recorded = original.with_leg(DriftLeg.LOCAL, _KILLED_RED)
        assert recorded.sample == _sample(remote=_PASS, local=_KILLED_RED)
        assert original.sample == _sample(remote=_PASS)

    def test_concluded_clears_the_owed_check_and_keeps_the_count(self) -> None:
        original = _owed(land_count=9, sample=_sample(remote=_PASS, local=_PASS))
        assert original.concluded() == DriftCheckState(land_count=9, owed=False, sample=None)
        assert original.owed is True

    def test_resampled_drops_the_sample_and_stays_owed(self) -> None:
        original = _owed(land_count=9, sample=_sample(remote=_PASS, local=_KILLED_RED))
        assert original.resampled() == DriftCheckState(land_count=9, owed=True, sample=None)
        assert original.sample is not None


class TestInvariants:
    def test_a_sample_on_a_check_not_owed_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r'sample.*owed.*abc123'):
            DriftCheckState(land_count=1, owed=False, sample=_sample())

    def test_with_sample_on_a_check_not_owed_is_refused(self) -> None:
        with pytest.raises(ValueError, match='owed'):
            DriftCheckState(land_count=1).with_sample(_sample())

    def test_with_sample_on_a_sampled_check_is_refused(self) -> None:
        state = _owed(sample=_sample())
        with pytest.raises(ValueError, match=r'already sampled.*abc123'):
            state.with_sample(_sample(remote=_PASS))

    def test_with_leg_on_a_recorded_leg_is_refused(self) -> None:
        state = _owed(sample=_sample(remote=_PASS))
        with pytest.raises(ValueError, match=r'remote.*already recorded'):
            state.with_leg(DriftLeg.REMOTE, _KILLED_RED)

    def test_with_leg_with_no_sample_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r'no sample.*local'):
            _owed().with_leg(DriftLeg.LOCAL, _PASS)


class TestPendingLegs:
    def test_pending_legs_are_exactly_the_unrecorded_ones(self) -> None:
        assert _sample().pending_legs == (DriftLeg.LOCAL, DriftLeg.REMOTE)
        assert _sample(local=_PASS).pending_legs == (DriftLeg.REMOTE,)
        assert _sample(local=_PASS, remote=_PASS).pending_legs == ()

    def test_a_covering_first_leg_leaves_only_local_pending(self) -> None:
        assert _sample(remote=_PASS).pending_legs == (DriftLeg.LOCAL,)

    def test_leg_reads_the_recorded_result(self) -> None:
        sample = _sample(remote=_PASS)
        assert sample.leg(DriftLeg.REMOTE) == _PASS
        assert sample.leg(DriftLeg.LOCAL) is None


class TestStoreRoundTrip:
    def test_round_trip_keeps_the_count_the_owed_flag_and_full_results(self, tmp_path: Path) -> None:
        store = DriftStateStore(tmp_path / 'drift.json')
        state = _owed(land_count=7, sample=_sample(remote=_PASS, local=_KILLED_RED))
        store.save(state)
        loaded = store.load()
        assert loaded == state
        assert loaded.sample is not None
        local = loaded.sample.local
        assert local is not None
        assert (local.passed, local.category, local.incomplete_causes) == (
            False, 'infra_kill', ['killed'],
        )

    def test_round_trip_keeps_the_owed_landings(self, tmp_path: Path) -> None:
        store = DriftStateStore(tmp_path / 'drift.json')
        state = DriftCheckState(land_count=11, owed=True, owed_landings=5, sample=_sample(remote=_PASS))
        store.save(state)
        assert store.load() == state

    def test_a_file_without_owed_landings_loads_a_zero_count(self, tmp_path: Path) -> None:
        path = tmp_path / 'drift.json'
        path.write_text('{"land_count": 7, "owed": true, "sample": null}')
        assert DriftStateStore(path).load() == DriftCheckState(land_count=7, owed=True, owed_landings=0)

    def test_round_trip_keeps_a_moved_remote_leg(self, tmp_path: Path) -> None:
        store = DriftStateStore(tmp_path / 'drift.json')
        state = _owed(sample=_sample(local=_PASS).remote_moved('desktop'))
        store.save(state)
        assert store.load() == state

    def test_a_sample_written_without_a_move_loads_on_its_first_host(self, tmp_path: Path) -> None:
        path = tmp_path / 'drift.json'
        path.write_text(
            '{"land_count": 7, "owed": true, "sample": {"merge_sha": "abc", "task_id": "1",'
            ' "request_id": "r", "first_host": "laptop", "local": null, "remote": null}}'
        )
        sample = DriftStateStore(path).load().sample
        assert sample is not None
        assert (sample.remote_moved_to, sample.remote_host) == (None, 'laptop')

    def test_round_trip_with_no_sample(self, tmp_path: Path) -> None:
        store = DriftStateStore(tmp_path / 'drift.json')
        store.save(DriftCheckState(land_count=4))
        assert store.load() == DriftCheckState(land_count=4)

    def test_a_fresh_store_reads_the_file_another_store_wrote(self, tmp_path: Path) -> None:
        path = tmp_path / 'drift.json'
        state = _owed(sample=_sample(remote=_PASS))
        DriftStateStore(path).save(state)
        assert DriftStateStore(path).load() == state

    def test_save_creates_parent_dirs(self, tmp_path: Path) -> None:
        path = tmp_path / 'a' / 'b' / 'drift.json'
        DriftStateStore(path).save(DriftCheckState(land_count=5))
        assert json.loads(path.read_text())['land_count'] == 5


class TestStoreLoadIsFailSafe:
    def test_a_missing_file_loads_the_default_without_a_warning(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING):
            assert DriftStateStore(tmp_path / 'missing.json').load() == DriftCheckState()
        assert caplog.records == []

    @pytest.mark.parametrize('content', [
        pytest.param('{ not json', id='corrupt-json'),
        pytest.param('[]', id='not-an-object'),
        pytest.param('{}', id='missing-land-count'),
        pytest.param('{"land_count": "7", "owed": false}', id='wrong-typed-count'),
        pytest.param('{"land_count": null, "owed": false}', id='null-count'),
        pytest.param('{"land_count": 7, "owed": "yes"}', id='wrong-typed-owed'),
        pytest.param('{"land_count": 7, "owed": null}', id='null-owed'),
        pytest.param('{"land_count": 7, "owed": true, "sample": "abc"}', id='sample-not-an-object'),
        pytest.param(
            '{"land_count": 7, "owed": true, "sample": {"merge_sha": "abc"}}',
            id='sample-missing-fields',
        ),
        pytest.param(
            '{"land_count": 7, "owed": false, "sample": {"merge_sha": "abc", "task_id": "1",'
            ' "request_id": "r", "first_host": "laptop", "local": null, "remote": null}}',
            id='sample-on-a-check-not-owed',
        ),
        pytest.param(
            '{"land_count": 7, "owed": true, "sample": {"merge_sha": "abc", "task_id": "1",'
            ' "request_id": "r", "first_host": "laptop", "local": {"bogus": 1}, "remote": null}}',
            id='leg-not-a-verify-result',
        ),
    ])
    def test_an_unreadable_file_loads_the_default_and_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, content: str,
    ) -> None:
        path = tmp_path / 'drift.json'
        path.write_text(content)
        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            assert DriftStateStore(path).load() == DriftCheckState()
        assert [r.levelno for r in caplog.records] == [logging.WARNING]
        assert str(path) in caplog.records[0].getMessage()


class TestStoreMigratesTheDeferralFormat:
    def test_an_owed_deferral_count_loads_as_an_owed_check(self, tmp_path: Path) -> None:
        path = tmp_path / 'drift.json'
        path.write_text('{"land_count": 7, "consecutive_deferrals": 2}')
        loaded = DriftStateStore(path).load()
        assert loaded == DriftCheckState(land_count=7, owed=True, sample=None)
        assert loaded.owed_landings == 0

    def test_no_deferrals_loads_as_not_owed(self, tmp_path: Path) -> None:
        path = tmp_path / 'drift.json'
        path.write_text('{"land_count": 7, "consecutive_deferrals": 0}')
        assert DriftStateStore(path).load() == DriftCheckState(land_count=7, owed=False)

    def test_a_count_only_file_loads_as_not_owed(self, tmp_path: Path) -> None:
        path = tmp_path / 'drift.json'
        path.write_text('{"land_count": 7}')
        assert DriftStateStore(path).load() == DriftCheckState(land_count=7, owed=False)


class TestInMemoryStore:
    def test_a_pathless_store_keeps_its_state_across_save_and_load(self) -> None:
        store = DriftStateStore(None)
        assert store.load() == DriftCheckState()
        state = _owed(sample=_sample(remote=_PASS))
        store.save(state)
        assert store.load() == state

    def test_pathless_stores_do_not_share_state(self) -> None:
        DriftStateStore(None).save(_owed())
        assert DriftStateStore(None).load() == DriftCheckState()
