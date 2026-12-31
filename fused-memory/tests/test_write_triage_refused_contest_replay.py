"""The shipped triage path marks exactly what the e1 lever arm marked, with the arm's M3 gain.

The arm (``scripts/run_write_triage_m3_levers.py::mark_refused_contest``) was
scored from a rule about its rows. Here every committed replay case goes
through the real ``triage_write`` at its measured cosines and the guard knobs
the arm ran under, with a judge that answers as the arm's baseline ``f3p`` did.
Committed files only; no model is called.

The raters judged each write against one target. On a via-sibling case the
judge named an earlier child of that target, so the shipped mark goes on the
child; the case is still scored against the rated target, as every arm is.
"""
from __future__ import annotations

import asyncio
import functools
import json
import types
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _fm_helpers import load_script_module
from server.write_triage_harness import search_candidate

from fused_memory.memory_metadata import AMENDMENT_KIND, PARENT_ID_KEY
from fused_memory.models.memory import MemoryResult
from fused_memory.server.write_triage import (
    OUTCOME_STORED,
    BandDecision,
    TriageFailOpenCounter,
    TriageJudgeVerdict,
    triage_write,
)
from fused_memory.services.memory_reads import SearchResults

pytestmark = [pytest.mark.medium, pytest.mark.xdist_group('refused_contest_replay')]

_ROOT = Path(__file__).parent.parent
_SCRIPTS = _ROOT / 'scripts'
_CALIBRATION = _ROOT / 'calibration'
_WRITE = 'the text of the write under test'
#: A write whose cosine the soak could not measure cleared the guard in every arm.
_UNMEASURED_COSINE = 1.0
_E1_ARM = 'e1-mark-refused-contests'


def _script(name: str) -> types.ModuleType:
    return load_script_module(_SCRIPTS / f'{name}.py', mod_name=name)


@functools.cache
def _inputs() -> dict[str, Any]:
    return _script('score_write_triage_m3_levers').committed_inputs()


@functools.cache
def _baseline_rows() -> dict[str, dict[str, Any]]:
    path = _CALIBRATION / 'write_triage_m3_lever_arms' / 'f3p.jsonl'
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return {row['entry_id']: row for row in rows}


def _named_id(case: Any) -> str:
    """The slate record the judge matched: the target, or an earlier child of it."""
    return f'child-of-{case.target_id}' if case.via_sibling else case.target_id


def _slate(case: Any) -> list[MemoryResult]:
    cosine = _UNMEASURED_COSINE if case.source_cosine is None else case.source_cosine
    link = {'kind': AMENDMENT_KIND, PARENT_ID_KEY: case.target_id} if case.via_sibling else None
    content = _WRITE if case.near_verbatim else 'the text of an earlier record'
    return [search_candidate(_named_id(case), cosine, content=content, extra_metadata=link)]


def _service(case: Any) -> types.SimpleNamespace:
    """The guard knobs the arm ran under, and the one-record slate the case was matched on."""
    return types.SimpleNamespace(
        config=types.SimpleNamespace(write_triage=types.SimpleNamespace(
            enabled=True, candidate_k=20, t_high=0.90, t_low=0.50,
            min_parent_cosine=0.60, hoist_max_cosine_gap=0.05,
        )),
        search=AsyncMock(return_value=SearchResults(_slate(case))),
        cosine_to_memories=AsyncMock(return_value={case.target_id: case.cos_parent}),
    )


def _verdict(case: Any) -> TriageJudgeVerdict | None:
    outcome = _baseline_rows()[case.entry_id]['judge_outcome']
    if outcome is None:
        return None
    return TriageJudgeVerdict(outcome, None if outcome == OUTCOME_STORED else _named_id(case))


async def _replay() -> dict[str, BandDecision]:
    counter = TriageFailOpenCounter(time_provider=lambda: 1000.0)
    routes = _script('write_triage_m3_replay_cases').Route
    decisions = {
        case.entry_id: await triage_write(
            _service(case),
            content=_WRITE,
            project_id=case.project,
            counter=counter,
            judge=AsyncMock(return_value=_verdict(case)),
            caller_owns_attach_keys=case.route is routes.FORCE_STORED,
            caller_declares_supersession=case.route is routes.SUPERSESSION,
        )
        for case in _inputs()['features']
    }
    assert counter.live_count() == 0, 'a replayed write failed open'
    return decisions


@functools.cache
def _decisions() -> dict[str, BandDecision]:
    return asyncio.run(_replay())


def _shipped_items() -> list[dict[str, Any]]:
    """Each replayed write as the reader scorer reads the shipped path."""
    cases = _script('write_triage_m3_replay_cases')
    items = []
    for case in _inputs()['features']:
        decision = _decisions()[case.entry_id]
        item = cases.item_row(case, decision.outcome)
        items.append(item if decision.disputed_id is None else {**item, 'disputed_id': case.target_id})
    return items


def test_every_write_is_routed_as_the_arm_routed_it():
    routed = {entry: row['routed_outcome'] for entry, row in _baseline_rows().items()}

    assert len(routed) == 673
    assert {entry: decision.outcome for entry, decision in _decisions().items()} == routed


def test_the_marked_writes_are_the_arms_and_each_names_the_judged_record():
    refused = _script('run_write_triage_m3_levers').mark_refused_contest
    cases = {case.entry_id: case for case in _inputs()['features']}
    expected = {
        entry: _named_id(cases[entry]) for entry, row in _baseline_rows().items() if refused(row)
    }

    marked = {
        entry: decision.disputed_id for entry, decision in _decisions().items()
        if decision.disputed_id is not None
    }

    assert len(expected) == 28
    assert marked == expected


def test_the_shipped_shape_earns_the_arms_hidden_correction_gain():
    """The bound is the upper end of the committed arm's interval, -0.041 [-0.061, -0.024]."""
    levers = _script('score_write_triage_m3_levers')
    inputs = _inputs()
    baseline = levers.arm_items(
        inputs['soak_items'], inputs['features'], _baseline_rows().values(),
    )
    report = json.loads((_CALIBRATION / 'write_triage_m3_levers_report.json').read_text())

    paired = levers.paired_delta(_shipped_items(), baseline, inputs['verdicts'], inputs['strata'])

    assert paired['m3_delta'] <= -0.024
    assert paired['m3_delta'] == report['arms'][_E1_ARM]['paired_vs_baseline']['m3_delta']
