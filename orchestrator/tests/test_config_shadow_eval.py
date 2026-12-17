"""ShadowEvalConfig: the live-shadow-eval knobs (plans/live-shadow-eval-prd.md C6).

Fixtures are module-local (no conftest edit), following
test_config_reload_integration_gate.py's real-load_config reload rig.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner
from pydantic import ValidationError
from shared.roles import RoleName

from orchestrator.cli import main
from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    ShadowEvalConfig,
    TimeoutsConfig,
    apply_reload,
    census_config_keys,
    load_config,
    production_work_limit_secs,
    stuck_limit_shortfall,
)
from orchestrator.evals.configs import get_config_by_name
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.shadow_types import ShadowShape

_FULL_BLOCK = {
    'enabled': True,
    'sample_rate': 0.25,
    'shapes': ['implementer', 'architect-consequence'],
    'candidates': ['glm-5.3-endpoint', 'kimi-endpoint@one-step'],
    'end_to_end_candidates': ['kimi-endpoint@one-step'],
    'control': 'glm-5.3-endpoint',
    'daily_budget_usd': 25.0,
    'settle_deadline_hours': 72.0,
    'failure_streak_pause': 3,
    'cost_ratio_ceiling': 2.5,
    'n_min': 20,
    'seed': 7,
    'consequence_implementer': 'implementer-fable52-high',
}


class TestDefaults:
    def test_code_defaults(self):
        cfg = ShadowEvalConfig()
        assert cfg.enabled is False
        assert cfg.sample_rate == 0.0
        assert cfg.shapes == []
        assert cfg.candidates == []
        assert cfg.end_to_end_candidates == []
        assert cfg.control is None
        assert cfg.daily_budget_usd == 50.0
        assert cfg.settle_deadline_hours == 168.0
        assert cfg.failure_streak_pause == 5
        assert cfg.cost_ratio_ceiling == 3.0
        assert cfg.n_min == 12
        assert cfg.seed == 0
        assert cfg.consequence_implementer == 'implementer-opus-xhigh-control'
        assert cfg.stuck_active_hours == 24.0

    def test_the_default_consequence_implementer_names_an_implementer_config(self):
        incumbent = get_config_by_name(ShadowEvalConfig().consequence_implementer)
        assert incumbent is not None
        assert incumbent.role is RoleUnderTest.IMPLEMENTER

    @pytest.mark.usefixtures('code_default_config')
    def test_orchestrator_config_carries_the_code_defaults(self):
        assert OrchestratorConfig().shadow_eval == ShadowEvalConfig()


class TestValidation:
    @pytest.mark.parametrize(
        'overrides,named',
        [
            ({'sample_rate': -0.1}, 'sample_rate'),
            ({'sample_rate': 1.1}, 'sample_rate'),
            ({'daily_budget_usd': -1}, 'daily_budget_usd'),
            ({'settle_deadline_hours': 0}, 'settle_deadline_hours'),
            ({'failure_streak_pause': 0}, 'failure_streak_pause'),
            ({'cost_ratio_ceiling': 0}, 'cost_ratio_ceiling'),
            ({'n_min': 0}, 'n_min'),
            ({'shapes': ['reviewer']}, 'shapes'),
            ({'candidates': ['']}, 'candidates'),
            ({'candidates': ['c'], 'end_to_end_candidates': ['ghost']}, 'ghost'),
            ({'candidates': ['c'], 'control': 'ghost'}, 'ghost'),
            ({'control': ''}, 'control'),
            ({'consequence_implementer': ''}, 'consequence_implementer'),
            ({'stuck_active_hours': 0}, 'stuck_active_hours'),
        ],
    )
    def test_out_of_contract_values_are_rejected(self, overrides, named):
        with pytest.raises(ValidationError) as excinfo:
            ShadowEvalConfig.model_validate(overrides)
        assert named in str(excinfo.value)

    def test_yaml_shape_strings_parse_to_the_enum(self):
        cfg = ShadowEvalConfig.model_validate({'shapes': ['implementer']})
        assert cfg.shapes == [ShadowShape.IMPLEMENTER]
        assert cfg.shapes[0] is ShadowShape.IMPLEMENTER

    def test_a_listed_control_is_accepted(self):
        cfg = ShadowEvalConfig(candidates=['a', 'b'], control='a')
        assert cfg.control == 'a'


@pytest.mark.parametrize('leaf', list(ShadowEvalConfig.model_fields))
def test_every_leaf_is_green_tier(leaf):
    assert f'shadow_eval.{leaf}' in RELOADABLE_FIELDS


def test_the_stuck_limit_is_hot_reloadable():
    assert 'shadow_eval.stuck_active_hours' in RELOADABLE_FIELDS


@pytest.mark.usefixtures('code_default_config')
class TestStuckLimitCoversProduction:
    """A shadow cell's stuck-catcher is never shorter than production's longest limit on the same work."""

    def test_productions_longest_work_limit_over_the_code_defaults(self):
        config = OrchestratorConfig()

        assert production_work_limit_secs(config) == 14400.0
        assert config.invocation_timeout_by_role[RoleName.LEAF_OWNER] == 14400.0

    @pytest.mark.parametrize(
        'overrides, bound_by, limit',
        [
            ({'verify_cold_command_timeout_secs': 20000.0}, 'verify_cold_command_timeout_secs', '20000'),
            ({'verify_command_timeout_secs': 20000.0}, 'verify_command_timeout_secs', '20000'),
            ({'invocation_timeout': 20000.0}, 'invocation_timeout', '20000'),
            ({'timeouts': TimeoutsConfig(architect=20000.0)}, 'timeouts.architect', '20000'),
        ],
    )
    def test_a_shorter_stuck_limit_is_refused_naming_both_values_and_the_limit(
        self, overrides, bound_by, limit,
    ):
        with pytest.raises(ValueError) as excinfo:
            OrchestratorConfig(shadow_eval=ShadowEvalConfig(stuck_active_hours=5.0), **overrides)

        message = str(excinfo.value)
        assert 'shadow_eval.stuck_active_hours' in message
        assert '5.0' in message and limit in message
        assert bound_by in message

    @pytest.mark.parametrize('hours', [4.0, 24.0])
    def test_an_equal_or_longer_stuck_limit_is_accepted(self, hours):
        config = OrchestratorConfig(shadow_eval=ShadowEvalConfig(stuck_active_hours=hours))

        assert config.shadow_eval.stuck_active_hours * 3600 >= production_work_limit_secs(config)

    def test_a_modules_own_verify_timeout_counts_once_the_module_is_registered(
        self, tmp_path: Path, monkeypatch,
    ):
        module = tmp_path / 'pkg'
        module.mkdir()
        (module / 'orchestrator.yaml').write_text(
            'test_command: test-pkg\nverify_command_timeout_secs: 100000\n',
        )
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(tmp_path))
        path = tmp_path / 'dark-factory-orchestrator.yaml'
        path.write_text(yaml.safe_dump({'project_root': str(tmp_path)}))

        config = load_config(path)

        assert production_work_limit_secs(config) == 100000.0
        shortfall = stuck_limit_shortfall(config)
        assert shortfall is not None
        assert 'pkg/orchestrator.yaml:verify_command_timeout_secs=100000' in shortfall


class TestRetiredKeys:
    """The keys the one-draw, no-slot redesign retired are refused by name, not ignored (task 11756)."""

    @pytest.mark.parametrize(
        'key,value', [('max_concurrent', 2), ('candidate_sample_rates', {})],
    )
    def test_a_retired_key_is_refused_naming_it_and_the_prd(self, key, value):
        with pytest.raises(ValidationError) as excinfo:
            ShadowEvalConfig.model_validate({key: value})

        message = str(excinfo.value)
        assert f'shadow_eval.{key}' in message
        assert 'retired' in message
        assert 'plans/live-shadow-eval-prd.md' in message

    def test_load_config_refuses_a_project_yaml_still_setting_one(
        self, tmp_path: Path, monkeypatch,
    ):
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(tmp_path))
        path = tmp_path / 'dark-factory-orchestrator.yaml'
        path.write_text(yaml.safe_dump({
            'project_root': str(tmp_path), 'shadow_eval': {'max_concurrent': 2},
        }))

        with pytest.raises(ValidationError, match='max_concurrent'):
            load_config(path)


def _write_yaml(tmp_path: Path, block: dict) -> Path:
    path = tmp_path / 'orchestrator.yaml'
    path.write_text(yaml.safe_dump({'shadow_eval': block}))
    return path


class TestCensusAndCli:
    def test_a_full_block_is_known_and_check_config_passes(self, tmp_path):
        path = _write_yaml(tmp_path, _FULL_BLOCK)
        assert census_config_keys(path).unknown == []
        result = CliRunner().invoke(main, ['check-config', '--config', str(path)])
        assert result.exit_code == 0, result.output

    def test_a_typo_is_named_and_check_config_fails(self, tmp_path):
        block = {k: v for k, v in _FULL_BLOCK.items() if k != 'enabled'}
        block['enabeld'] = True
        path = _write_yaml(tmp_path, block)
        assert [key.path for key in census_config_keys(path).unknown] == ['shadow_eval.enabeld']
        result = CliRunner().invoke(main, ['check-config', '--config', str(path)])
        assert result.exit_code == 1, result.output
        assert 'shadow_eval.enabeld' in result.output


@pytest.mark.usefixtures("code_default_config")
class TestApplyReload:
    def test_a_retune_applies_in_place_and_the_report_serialises(self):
        live = OrchestratorConfig()
        held = live.shadow_eval
        fresh = OrchestratorConfig(
            shadow_eval=ShadowEvalConfig(sample_rate=0.5, candidates=['glm-5.3-endpoint']),
        )

        report = apply_reload(live, fresh)

        assert report['reloaded'] is True, report['error']
        for path in ('shadow_eval.sample_rate', 'shadow_eval.candidates'):
            assert path in report['applied']
            assert path not in report['restart_required']
        assert live.shadow_eval is held
        assert held.sample_rate == 0.5
        assert held.candidates == ['glm-5.3-endpoint']
        json.dumps(report)


def _config_reload_rows(event_store: EventStore) -> list[dict]:
    conn = sqlite3.connect(str(event_store.db_path))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT * FROM events WHERE event_type = 'config_reload' ORDER BY id",
        ).fetchall()
    finally:
        conn.close()
    return [dict(r) for r in rows]


class TestHarnessReload:
    @pytest.mark.asyncio
    async def test_enabling_shadow_eval_is_a_hot_reload_with_an_audit_row(
        self, tmp_path: Path, monkeypatch,
    ):
        config_path = tmp_path / 'orchestrator.yaml'
        config_path.write_text(yaml.safe_dump({'shadow_eval': {'enabled': False}}))
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
        harness = Harness(load_config())
        harness.event_store = EventStore(tmp_path / 'events.db', 'run-test-0001')

        config_path.write_text(yaml.safe_dump({
            'shadow_eval': {'enabled': True, 'candidates': ['glm-5.3-endpoint']},
        }))
        report = await harness.reload_config()

        assert report['reloaded'] is True, report['error']
        assert 'shadow_eval.enabled' in report['applied']
        assert 'shadow_eval.candidates' in report['applied']
        assert harness.config.shadow_eval.enabled is True
        rows = _config_reload_rows(harness.event_store)
        assert len(rows) == 1
        assert 'shadow_eval.enabled' in json.loads(rows[0]['data'])['applied']
