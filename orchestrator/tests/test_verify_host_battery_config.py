"""The ``verify_host_battery`` config submodel: its thresholds and their one invariant (task 9050)."""
from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from orchestrator.config import OrchestratorConfig
from orchestrator.verify_host_battery_config import check_battery_thresholds

_BAD_PAIRS = [(70, 60), (-1, 60), (40, 101), (-5, -1), (101, 101)]


def _config(tmp_path: Path, floor: int, readmit: int) -> OrchestratorConfig:
    return OrchestratorConfig.model_validate({
        'project_root': tmp_path,
        'verify_host_battery': {'floor_percent': floor, 'readmit_percent': readmit},
    })


def test_thresholds_round_trip(tmp_path: Path) -> None:
    battery = _config(tmp_path, 35, 70).verify_host_battery

    assert (battery.floor_percent, battery.readmit_percent) == (35, 70)


@pytest.mark.parametrize(('floor', 'readmit'), _BAD_PAIRS)
def test_config_rejects_a_bad_pair_naming_the_field_and_values(
    tmp_path: Path, floor: int, readmit: int,
) -> None:
    with pytest.raises(ValidationError) as caught:
        _config(tmp_path, floor, readmit)

    message = str(caught.value)
    assert 'verify_host_battery' in message
    assert f'floor_percent={floor}' in message
    assert f'readmit_percent={readmit}' in message


@pytest.mark.parametrize(('floor', 'readmit'), [(50, 50), (0, 0), (0, 100), (100, 100)])
def test_config_accepts_ordered_pairs_in_range(tmp_path: Path, floor: int, readmit: int) -> None:
    battery = _config(tmp_path, floor, readmit).verify_host_battery

    assert (battery.floor_percent, battery.readmit_percent) == (floor, readmit)


@pytest.mark.parametrize(('floor', 'readmit'), _BAD_PAIRS)
def test_check_battery_thresholds_names_both_values(floor: int, readmit: int) -> None:
    with pytest.raises(ValueError) as caught:
        check_battery_thresholds(floor, readmit)

    message = str(caught.value)
    assert f'floor_percent={floor}' in message
    assert f'readmit_percent={readmit}' in message


@pytest.mark.parametrize(('floor', 'readmit'), [(40, 60), (50, 50), (0, 0)])
def test_check_battery_thresholds_accepts_ordered_pairs(floor: int, readmit: int) -> None:
    check_battery_thresholds(floor, readmit)
