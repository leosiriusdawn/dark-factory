"""INV-16 lane-budgets-exceed-verify-timeouts: lane timing budgets derive from the merge-verify budget."""

from __future__ import annotations

import ast
import dataclasses
import textwrap
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import yaml
from _merge_lane_fakes import make_lane

from orchestrator.config import (
    MergeVerifyProgressConfig,
    OrchestratorConfig,
    diff_config,
    load_config,
)
from orchestrator.harness import Harness
from orchestrator.merge_lane import liveness
from orchestrator.merge_lane.types import LaneTimingBudgets
from orchestrator.verify_budget import LANE_BUDGETS_INVARIANT, LaneTimingConfigError

_FIXTURE = Path(__file__).parent / 'fixtures' / 'lane_budget_below_timeout.yaml'
_MERGE_LANE_SRC = Path(__file__).resolve().parents[1] / 'src' / 'orchestrator' / 'merge_lane'
_RETIRED_TIMING_CONSTANTS = frozenset({
    'INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS',
    'INFLIGHT_VERIFY_PROGRESS_PROBE_SECS',
    'RESOURCE_AUDIT_WORKTREE_GRACE_SECS',
    'PERIODIC_REAP_MIN_AGE_SECS',
})


def _load(tmp_path: Path, block: dict[str, Any]) -> OrchestratorConfig:
    path = tmp_path / 'dark-factory-orchestrator.yaml'
    path.write_text(yaml.safe_dump({'project_root': str(tmp_path), **block}))
    return load_config(path)


def _registry_timing(config: OrchestratorConfig) -> LaneTimingBudgets:
    return LaneTimingBudgets.derive(config, [None, *config.module_configs_or_empty.values()])


def _timing_tuple(t: LaneTimingBudgets) -> tuple[float, float, float, float, float]:
    return (
        t.authorised_command_budget_secs,
        t.no_progress_budget_secs,
        t.no_progress_probe_secs,
        t.worktree_grace_secs,
        t.periodic_reap_min_age_secs,
    )


def _assert_names(err: pytest.ExceptionInfo[LaneTimingConfigError], *values: str) -> None:
    message = str(err.value)
    assert LANE_BUDGETS_INVARIANT in message
    for value in values:
        assert value in message, (value, message)


class TestLoadTimeDerivation:
    def test_a_no_progress_pin_above_the_authorised_budget_loads(self, tmp_path: Path) -> None:
        config = _load(tmp_path, {
            'verify_command_timeout_secs': 7200,
            'merge_verify_cold_command_timeout_secs': 7200,
            'merge_verify_progress': {'no_progress_budget_secs': 9000},
        })
        timing = _registry_timing(config)
        assert timing.authorised_command_budget_secs == 7200.0
        assert timing.no_progress_budget_secs == 9000.0

    def test_the_seeded_fixture_pin_below_the_merge_cold_budget_is_refused(self) -> None:
        with pytest.raises(LaneTimingConfigError) as err:
            load_config(_FIXTURE)
        _assert_names(err, '9000', '10800')
        assert err.value.invariant == LANE_BUDGETS_INVARIANT
        assert {err.value.left_value, err.value.right_value} == {9000.0, 10800.0}

    def test_a_pin_below_the_root_cold_fallthrough_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(LaneTimingConfigError) as err:
            _load(tmp_path, {
                'verify_command_timeout_secs': 7200,
                'merge_verify_cold_command_timeout_secs': None,
                'verify_cold_command_timeout_secs': 10800,
                'merge_verify_progress': {'no_progress_budget_secs': 9000},
            })
        _assert_names(err, '9000', '10800')

    def test_a_modules_warm_budget_above_the_roots_drives_the_derivation(self, tmp_path: Path) -> None:
        module = tmp_path / 'pkg'
        module.mkdir()
        (module / 'orchestrator.yaml').write_text(
            'test_command: test-pkg\nverify_command_timeout_secs: 9000\n',
        )
        config = _load(tmp_path, {})
        timing = _registry_timing(config)
        assert timing.no_progress_budget_secs == 9600.0
        assert timing.worktree_grace_secs == 10800.0
        assert timing.periodic_reap_min_age_secs == 21600.0

    def test_reify_shaped_values(self, tmp_path: Path) -> None:
        config = _load(tmp_path, {
            'verify_command_timeout_secs': 7200,
            'merge_verify_cold_command_timeout_secs': 10800,
        })
        assert _timing_tuple(_registry_timing(config))[1:] == (11400.0, 60.0, 12600.0, 25200.0)
        assert liveness.INFLIGHT_MERGE_WORKTREE_LIVENESS_SECS == 10800

    def test_dark_factory_shaped_values(self, tmp_path: Path) -> None:
        config = _load(tmp_path, {
            'verify_command_timeout_secs': 7200,
            'verify_cold_command_timeout_secs': 10800,
            'merge_verify_cold_command_timeout_secs': 7200,
        })
        assert _timing_tuple(_registry_timing(config))[1:] == (7800.0, 60.0, 9000.0, 18000.0)

    def test_a_reap_floor_past_the_restart_window_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(LaneTimingConfigError) as err:
            _load(tmp_path, {
                'verify_command_timeout_secs': 7200,
                'merge_verify_cold_command_timeout_secs': 7200,
                'merge_verify_progress': {'reap_margin_secs': 250000},
            })
        _assert_names(err, '264400', '259200')

    def test_the_restart_window_check_is_off_when_the_window_is_disabled(self, tmp_path: Path) -> None:
        config = _load(tmp_path, {
            'verify_command_timeout_secs': 7200,
            'merge_verify_cold_command_timeout_secs': 7200,
            'orchestrator_restart_min_interval_secs': 0,
            'merge_verify_progress': {'reap_margin_secs': 250000},
        })
        assert _registry_timing(config).periodic_reap_min_age_secs == 264400.0


class TestOrderings:
    _BASE: dict[str, Any] = {
        'verify_command_timeout_secs': 7200,
        'merge_verify_cold_command_timeout_secs': 7200,
    }

    def test_a_probe_interval_at_the_no_progress_budget_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(LaneTimingConfigError) as err:
            _load(tmp_path, {**self._BASE, 'merge_verify_progress': {'probe_interval_secs': 7800}})
        _assert_names(err, 'probe', '7800')

    def test_a_zero_no_progress_margin_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(LaneTimingConfigError) as err:
            _load(tmp_path, {**self._BASE, 'merge_verify_progress': {'no_progress_margin_secs': 0}})
        _assert_names(err, '7200')

    def test_a_grace_at_the_reap_floor_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(LaneTimingConfigError) as err:
            _load(tmp_path, {**self._BASE, 'merge_verify_progress': {'worktree_grace_margin_secs': 10800}})
        _assert_names(err, '18000')


def test_a_merge_verify_progress_edit_is_restart_only() -> None:
    live = OrchestratorConfig()
    fresh = OrchestratorConfig(merge_verify_progress=MergeVerifyProgressConfig(no_progress_margin_secs=900))
    diff = diff_config(live, fresh)
    assert 'merge_verify_progress.no_progress_margin_secs' in diff.restart_required
    assert diff.applied_candidates == {}


@pytest.mark.asyncio
class TestWorkerHoldsItsTiming:
    async def test_the_snapshot_reports_the_timing_the_lane_was_built_with(self) -> None:
        reify = OrchestratorConfig(verify_command_timeout_secs=7200, merge_verify_cold_command_timeout_secs=10800)
        timing = LaneTimingBudgets.derive(reify, [None])
        lane = make_lane(MagicMock(), timing=timing)
        assert lane.timing_budgets == timing
        assert lane.snapshot()['timing_budgets'] == dataclasses.asdict(timing)

    async def test_a_bare_lane_takes_the_package_defaults_derivation_hermetically(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        other = tmp_path / 'other.yaml'
        other.write_text(yaml.safe_dump({'verify_command_timeout_secs': 20000}))
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(other))
        lane = make_lane(MagicMock())
        assert _timing_tuple(lane.timing_budgets)[1:] == (7800.0, 60.0, 9000.0, 18000.0)


@pytest.mark.asyncio
class TestHarnessDerivesTimingAtWorkerStart:
    async def test_a_breaking_config_refuses_worker_start(self, tmp_path: Path) -> None:
        harness = Harness(OrchestratorConfig(
            project_root=tmp_path,
            merge_verify_cold_command_timeout_secs=10800,
            merge_verify_progress=MergeVerifyProgressConfig(no_progress_budget_secs=9000),
        ))
        with pytest.raises(LaneTimingConfigError) as err:
            await harness._start_merge_worker()
        _assert_names(err, '9000', '10800')
        assert harness._merge_worker is None

    async def test_the_worker_derives_over_the_module_registry(self, tmp_path: Path) -> None:
        module = tmp_path / 'pkg'
        module.mkdir()
        (module / 'orchestrator.yaml').write_text(
            'test_command: test-pkg\nverify_command_timeout_secs: 9000\n',
        )
        harness = Harness(_load(tmp_path, {}))
        await harness._start_merge_worker()
        assert harness._merge_worker is not None
        assert harness._merge_worker.snapshot()['timing_budgets']['no_progress_budget_secs'] == 9600.0


def _is_literal(node: ast.expr | None) -> bool:
    if isinstance(node, ast.UnaryOp):
        node = node.operand
    return isinstance(node, ast.Constant)


def _target_name(target: ast.expr) -> str | None:
    if isinstance(target, ast.Name):
        return target.id
    if isinstance(target, ast.Attribute):
        return target.attr
    return None


def literal_timing_constant_lines(source: str) -> list[int]:
    """Lines assigning a literal to one of the retired lane timing constant names."""
    hits: list[int] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Assign):
            targets = node.targets
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
            targets = [node.target]
        else:
            continue
        if _is_literal(node.value) and any(
            _target_name(t) in _RETIRED_TIMING_CONSTANTS for t in targets
        ):
            hits.append(node.lineno)
    return hits


class TestNoLaneTimingConstantInTheMergeLane:
    def test_the_guard_reports_a_seeded_module_and_class_constant(self) -> None:
        seeded = textwrap.dedent("""\
            INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS = 5400.0
            class W:
                PERIODIC_REAP_MIN_AGE_SECS: float = 21600.0
            """)
        assert literal_timing_constant_lines(seeded) == [1, 3]

    @pytest.mark.medium
    def test_no_merge_lane_module_sets_a_lane_timing_budget_as_a_constant(self) -> None:
        sources = sorted(_MERGE_LANE_SRC.rglob('*.py'))
        assert sources
        hits = [
            f'{path.relative_to(_MERGE_LANE_SRC)}:{line}'
            for path in sources
            for line in literal_timing_constant_lines(path.read_text())
        ]
        assert hits == [], f'{LANE_BUDGETS_INVARIANT}: lane timing budgets set as constants at {hits}'
