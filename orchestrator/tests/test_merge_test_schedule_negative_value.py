"""negative_value.negative_value_lists: D14's two lists at main's head (task 12430).

The scene is the readout's git repo: modules alpha and beta, each with a test_command, and four test files.
The fit, the flake rows and the open owners are chosen so each list's membership and order follow from
model.value's arithmetic: U 1000 and F 25 make a class's catch value hazard x 25000, and K 0.05 makes a
file's flake cost its flake rate x 50. The scene's schedule store is cold, so no file has a cached guard flag
and each reads as a guard (state.py::_file_state's conservative default); guard and rest share one hazard here.
"""
from __future__ import annotations

from datetime import timedelta

import pytest
import yaml
from _merge_test_schedule_readout_scene import A1, A2, B1, B2, NOW, ReadoutScene

from orchestrator.config import load_config
from orchestrator.flake_ledger import FlakeOccurrenceRow
from orchestrator.merge_test_schedule.model import FileClass, ModelFit
from orchestrator.merge_test_schedule.negative_value import NegativeValueLists, negative_value_lists
from orchestrator.merge_test_schedule.plan import ScheduleUnavailable, ScheduleUnavailableReason

pytestmark = pytest.mark.medium

#: rest 10, recent red 100: the catch values, hazard x F x U at m = e = 1.
HAZARD = {
    FileClass.RECENT_RED: 4e-3, FileClass.OLDER_RED: 4e-4, FileClass.GUARD: 4e-4, FileClass.REST: 4e-4,
}
SECONDS = {A1: 30.0, A2: 30.0, B1: 30.0, B2: 15.0}
#: flake costs: A1 25, A2 50, B1 15, B2 5.
FLAKE_RATE = {A1: 0.5, A2: 1.0, B1: 0.3, B2: 0.1}
OWNERS = {f'{A1}::test_a1': '701', 'tests/test_b1.py::test_b1': '702'}


def _fit(flake_rate: dict[str, float] | None = FLAKE_RATE) -> ModelFit:
    return ModelFit(
        fit_id=7, fitted_at=NOW - timedelta(days=1), full_run_seconds=1000.0, seconds=SECONDS,
        flake_rate=flake_rate, hazard=HAZARD, catches={cls: 0 for cls in HAZARD},
    )


def _red(path: str) -> FlakeOccurrenceRow:
    """An isolation red of *path* a day ago, which makes it recently red."""
    return FlakeOccurrenceRow(
        id=1, observed_at=(NOW - timedelta(days=1)).isoformat(), test_id=f'{path}::test_red', project_id='scene',
        verdict='fails_in_isolation', call_site='merge_gate', runner='local', merge_sha=None, task_id=None,
        psi_cpu_some10=None, detail='{}',
    )


@pytest.fixture
def scene(tmp_path, monkeypatch) -> ReadoutScene:
    """conftest's autouse isolation sets ORCH_PROJECT_ROOT to tmp_path, which outranks the yaml's project_root,
    so it is pointed at the scene, whose module configs load_config discovers."""
    monkeypatch.delenv('ORCH_CONFIG_PATH', raising=False)
    built = ReadoutScene.build(tmp_path / 'project')
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(built.root))
    return built


def _lists(scene: ReadoutScene, **overrides) -> NegativeValueLists | ScheduleUnavailable:
    config = load_config(scene.write_config())
    arguments = {'fit': _fit(), 'flake_rows': [_red(A2)], 'open_owners': OWNERS, **overrides}
    return negative_value_lists(scene.root, config, now=NOW, **arguments)


def _listed(lists: NegativeValueLists) -> tuple[list[tuple], list[tuple]]:
    return (
        [(e.path, e.cls, e.seconds, e.catch_value, e.excess, e.owner) for e in lists.run_longer_than_value],
        [(e.path, e.cls, e.catch_value, e.flake_cost, e.owner) for e in lists.flake_costlier_than_value],
    )


class TestNegativeValueLists:
    def test_both_lists_ranked_with_their_owners(self, scene):
        lists = _lists(scene)

        assert isinstance(lists, NegativeValueLists), lists
        assert lists.head == scene.head()
        first, second = _listed(lists)
        assert first == [
            (A1, FileClass.GUARD, 30.0, pytest.approx(10.0), pytest.approx(20.0), '701'),
            (B1, FileClass.GUARD, 30.0, pytest.approx(10.0), pytest.approx(20.0), '702'),
            (B2, FileClass.GUARD, 15.0, pytest.approx(10.0), pytest.approx(5.0), None),
        ]
        assert second == [
            (A1, FileClass.GUARD, pytest.approx(10.0), pytest.approx(25.0), '701'),
            (B1, FileClass.GUARD, pytest.approx(10.0), pytest.approx(15.0), '702'),
        ]

    def test_a_recently_red_file_is_valued_at_the_recent_red_hazard(self, scene):
        lists = _lists(scene)

        assert isinstance(lists, NegativeValueLists)
        assert A2 not in {entry.path for entry in lists.run_longer_than_value}
        assert A1 in {entry.path for entry in lists.run_longer_than_value}
        assert A2 not in {entry.path for entry in lists.flake_costlier_than_value}

    def test_without_the_red_the_same_file_is_listed(self, scene):
        lists = _lists(scene, flake_rows=[])

        assert isinstance(lists, NegativeValueLists)
        assert A2 in {entry.path for entry in lists.run_longer_than_value}

    def test_the_first_list_is_capped(self, scene):
        lists = _lists(scene, cap=2)

        assert isinstance(lists, NegativeValueLists)
        assert [entry.path for entry in lists.run_longer_than_value] == [A1, B1]
        assert lists.run_longer_total == 3

    def test_a_fit_with_no_flake_rate_has_an_empty_second_list(self, scene):
        lists = _lists(scene, fit=_fit(flake_rate=None))

        assert isinstance(lists, NegativeValueLists)
        assert lists.flake_costlier_than_value == ()
        assert len(lists.run_longer_than_value) == 3

    def test_an_unavailable_snapshot_is_returned(self, scene):
        for module in ('alpha', 'beta'):
            (scene.root / module / 'orchestrator.yaml').write_text(yaml.safe_dump({'lint_command': 'true'}))

        lists = _lists(scene)

        assert isinstance(lists, ScheduleUnavailable)
        assert lists.reason is ScheduleUnavailableReason.NO_MODULE_PLAN

    def test_planning_creates_no_store(self, scene):
        _lists(scene)

        assert not scene.store.path.exists()
        assert not scene.runs_db.exists()
