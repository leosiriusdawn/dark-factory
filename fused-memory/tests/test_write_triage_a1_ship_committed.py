"""The committed M3 re-run of the shipped a1 prompt re-derives from git alone (task 15751).

The checks are self-consistency only. Whether the figures are good enough is
the rule in ``calibration/write_triage_a1_ship/README.md`` and a human's call,
so no bound is asserted. Nothing here reads the live prompt or the arbiter: a
later prompt change leaves this file alone.
"""
from __future__ import annotations

import functools
import hashlib
import json
import types
from pathlib import Path
from typing import Any

import pytest
from _fm_helpers import load_script_module

pytestmark = pytest.mark.medium

_ROOT = Path(__file__).parent.parent
_CALIBRATION = _ROOT / 'calibration'
_STUDY_ARMS = _CALIBRATION / 'write_triage_m3_lever_arms'
_RERUN = _CALIBRATION / 'write_triage_a1_ship'

_BASELINE = 'f3p'
_JUDGED = ('f3p-repeat', 'a1-partial-dispute')
_COMBINED = 'a1-e1-combined'
_RERUN_ARMS = (*_JUDGED, _COMBINED)


def _script(name: str) -> types.ModuleType:
    return load_script_module(_ROOT / 'scripts' / f'{name}.py', mod_name=name)


@functools.cache
def _inputs() -> dict[str, Any]:
    return _script('score_write_triage_m3_levers').committed_inputs()


def _rows(directory: Path, arm: str) -> list[dict[str, Any]]:
    lines = (directory / f'{arm}.jsonl').read_text().splitlines()
    return [json.loads(line) for line in lines if line.strip()]


def _rerun_rows(arm: str) -> list[dict[str, Any]]:
    return _rows(_RERUN / 'm3_arms', arm)


@pytest.mark.parametrize('name', _RERUN_ARMS)
def test_each_arm_holds_one_row_per_case_of_the_studys_corpus(name: str) -> None:
    rows = _rerun_rows(name)
    assert sorted(row['entry_id'] for row in rows) == sorted(
        feature.entry_id for feature in _inputs()['features']
    )
    assert {row['cases_sha256'] for row in rows} == {
        row['cases_sha256'] for row in _rows(_STUDY_ARMS, _BASELINE)
    }


@pytest.mark.parametrize('name', _JUDGED)
def test_each_judged_arm_ran_its_frozen_prompt(name: str) -> None:
    prompt = _script('run_write_triage_m3_levers').arm_named(name).prompt
    assert {row['prompt_sha256'] for row in _rerun_rows(name)} == {
        hashlib.sha256(prompt.encode()).hexdigest(),
    }


def test_the_combined_arm_was_built_on_the_rerun_a1_verdicts() -> None:
    digest = _script('run_write_triage_m3_levers').parent_digest(_rerun_rows('a1-partial-dispute'))
    assert {row['parent_sha256'] for row in _rerun_rows(_COMBINED)} == {digest}


def test_the_combined_arms_paired_delta_re_derives_from_the_committed_rows() -> None:
    levers, inputs = _script('score_write_triage_m3_levers'), _inputs()

    def items(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return levers.arm_items(inputs['soak_items'], inputs['features'], rows)

    paired = levers.paired_delta(
        items(_rerun_rows(_COMBINED)), items(_rows(_STUDY_ARMS, _BASELINE)),
        inputs['verdicts'], inputs['strata'],
    )
    report = json.loads((_RERUN / 'm3_report.json').read_text())
    assert json.loads(json.dumps(paired)) == report['arms'][_COMBINED]['paired_vs_baseline']
