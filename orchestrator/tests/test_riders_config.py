"""The ``riders:`` config block (plans/followup-riders-prd.md §4.1, §3 decision 14)."""

from __future__ import annotations

import pytest
from _shipped_config import shipped_config
from pydantic import ValidationError
from shared.rider_ledger import RiderMode

from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, RidersConfig, apply_reload


def test_the_code_defaults(code_default_config: object) -> None:
    riders = OrchestratorConfig().riders

    assert riders == RidersConfig()
    assert riders.enabled is False
    assert riders.mode is RiderMode.OBSERVE
    assert riders.shadow_sample == 0.2
    assert riders.exclude_prd_hosts is False
    assert riders.max_offers == 5


@pytest.mark.parametrize('mode', list(RiderMode))
def test_every_mode_is_accepted(mode: RiderMode) -> None:
    assert RidersConfig.model_validate({'mode': mode.value}).mode is mode


@pytest.mark.parametrize('shadow_sample', [-0.01, 1.01])
def test_shadow_sample_outside_the_unit_interval_is_refused(shadow_sample: float) -> None:
    with pytest.raises(ValidationError):
        RidersConfig(shadow_sample=shadow_sample)


def test_max_offers_zero_is_refused() -> None:
    with pytest.raises(ValidationError):
        RidersConfig(max_offers=0)


def test_an_unknown_mode_is_refused() -> None:
    with pytest.raises(ValidationError):
        RidersConfig.model_validate({'mode': 'carry'})


def test_every_leaf_is_reloadable() -> None:
    leaves = {f'riders.{leaf}' for leaf in RidersConfig.model_fields}

    assert leaves
    assert leaves <= RELOADABLE_FIELDS


def test_a_max_offers_edit_reloads_live(code_default_config: object) -> None:
    live = OrchestratorConfig()
    fresh = OrchestratorConfig(riders=RidersConfig(max_offers=3))

    result = apply_reload(live, fresh)

    assert result['reloaded'] is True
    assert 'riders.max_offers' in result['applied']
    assert 'riders.max_offers' not in result['restart_required']
    assert live.riders.max_offers == 3


def test_a_mode_edit_from_observe_to_shadow_reloads_live(code_default_config: object) -> None:
    live = OrchestratorConfig()
    fresh = OrchestratorConfig(riders=RidersConfig(mode=RiderMode.SHADOW))

    result = apply_reload(live, fresh)

    assert result['reloaded'] is True
    assert 'riders.mode' in result['applied']
    assert live.riders.mode is RiderMode.SHADOW


@pytest.mark.medium
def test_the_shipped_config_observes(monkeypatch: pytest.MonkeyPatch) -> None:
    riders = shipped_config(monkeypatch).riders

    assert riders.enabled is True
    assert riders.mode is RiderMode.OBSERVE
