"""A remote narrow verdict counts only with per-command evidence (task 14033, docs/narrow-merge-gate.md).

``narrow_gate_evidence.remote_verdict_miss(wire, result)`` is the dispatcher's refusal: plan
identity for either colour, and for a pass a green unit per planned command plus a junit table
with an executed case for each pytest test leg that ran. It is driven here over scripted verdicts
on real docs and comments wires.
"""
from __future__ import annotations

import dataclasses
from pathlib import Path

import pytest
import pytest_asyncio
from _narrow_remote_host import COMMENTS_CHANGE, DOCS_CHANGE, evidenced_verdict, seeded_decision
from shared.junit_cases import CaseOutcome, CaseTimingTable, JunitCase

from orchestrator.leg_timings import LegCaseTimings
from orchestrator.narrow_gate_class import MergeGateResolution
from orchestrator.narrow_gate_evidence import remote_verdict_miss
from orchestrator.narrow_gate_wire import NarrowGateWire
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import UnitOutcome

pytestmark = pytest.mark.medium


async def _wire(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: dict[str, str]) -> NarrowGateWire:
    seeded = await seeded_decision(tmp_path, monkeypatch, change)
    return NarrowGateWire.of(seeded.decision, list(seeded.config.module_configs_or_empty.values()))


@pytest_asyncio.fixture
async def docs_wire(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> NarrowGateWire:
    return await _wire(tmp_path, monkeypatch, DOCS_CHANGE)


@pytest_asyncio.fixture
async def comments_wire(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> NarrowGateWire:
    wire = await _wire(tmp_path, monkeypatch, COMMENTS_CHANGE)
    assert {run.reason.split(':')[0] for run in wire.plan.runs if run.cmd is not None} == {'lint', 'pyright', 'pytest'}
    return wire


def _with_unit_outcome(result: VerifyResult, unit: str, outcome: UnitOutcome) -> VerifyResult:
    units = tuple(dataclasses.replace(u, outcome=outcome) if u.unit == unit else u for u in result.units or ())
    return dataclasses.replace(result, units=units)


def _table(*cases: JunitCase, below_floor: int = 0) -> tuple[LegCaseTimings, ...]:
    return (LegCaseTimings('pkg', None, CaseTimingTable(floor_secs=1.0, rows_below_floor=below_floor, cases=cases)),)


@pytest.mark.asyncio
class TestAnEvidencedVerdictCounts:
    async def test_a_docs_pass_with_its_evidence(self, docs_wire: NarrowGateWire) -> None:
        assert remote_verdict_miss(docs_wire, evidenced_verdict(docs_wire)) is None

    async def test_a_comments_pass_with_a_unit_per_check(self, comments_wire: NarrowGateWire) -> None:
        assert remote_verdict_miss(comments_wire, evidenced_verdict(comments_wire)) is None

    async def test_a_replayed_pytest_leg_needs_no_junit(self, docs_wire: NarrowGateWire) -> None:
        replayed = _with_unit_outcome(evidenced_verdict(docs_wire), 'module:pkg:test', UnitOutcome.CACHE_HIT)

        assert remote_verdict_miss(docs_wire, dataclasses.replace(replayed, case_timings=None)) is None

    async def test_rows_cut_below_the_timing_floor_count_as_executed(self, docs_wire: NarrowGateWire) -> None:
        cut = dataclasses.replace(evidenced_verdict(docs_wire), case_timings=_table(below_floor=1))

        assert remote_verdict_miss(docs_wire, cut) is None

    async def test_a_red_that_ran_the_plan_is_a_verdict(self, docs_wire: NarrowGateWire) -> None:
        red = dataclasses.replace(evidenced_verdict(docs_wire, passed=False), units=None, case_timings=None)

        assert remote_verdict_miss(docs_wire, red) is None


@pytest.mark.asyncio
class TestAnUnevidencedVerdictIsNoVerdict:
    async def test_no_narrow_gate(self, docs_wire: NarrowGateWire) -> None:
        miss = remote_verdict_miss(docs_wire, dataclasses.replace(evidenced_verdict(docs_wire), narrow_gate=None))

        assert miss is not None and 'docs_gate' in miss and 'full_gate' in miss

    async def test_another_resolution(self, docs_wire: NarrowGateWire) -> None:
        other = dataclasses.replace(evidenced_verdict(docs_wire), narrow_gate=MergeGateResolution.COMMENTS)

        miss = remote_verdict_miss(docs_wire, other)
        assert miss is not None and 'comments_gate' in miss

    async def test_a_plan_with_an_extra_run(self, docs_wire: NarrowGateWire) -> None:
        plan = docs_wire.plan.to_dict()
        extra = {**plan, 'runs': [*plan['runs'], plan['runs'][-1]]}

        miss = remote_verdict_miss(docs_wire, dataclasses.replace(evidenced_verdict(docs_wire), plan=extra))
        assert miss is not None and 'plan' in miss

    async def test_a_plan_with_a_changed_run(self, docs_wire: NarrowGateWire) -> None:
        plan = docs_wire.plan.to_dict()
        runs = [dict(run) for run in plan['runs']]
        runs[-1]['scoped_targets'] = ['pkg/tests/test_plain.py']
        changed = {**plan, 'runs': runs}

        miss = remote_verdict_miss(docs_wire, dataclasses.replace(evidenced_verdict(docs_wire), plan=changed))
        assert miss is not None and 'plan' in miss

    async def test_a_missing_unit(self, comments_wire: NarrowGateWire) -> None:
        verdict = evidenced_verdict(comments_wire)
        units = tuple(unit for unit in verdict.units or () if unit.unit != 'module:pkg:lint')

        miss = remote_verdict_miss(comments_wire, dataclasses.replace(verdict, units=units))
        assert miss is not None and 'module:pkg:lint' in miss

    async def test_a_red_unit_under_a_pass(self, docs_wire: NarrowGateWire) -> None:
        red_unit = _with_unit_outcome(evidenced_verdict(docs_wire), 'module:pkg:test', UnitOutcome.RAN_RED)

        miss = remote_verdict_miss(docs_wire, red_unit)
        assert miss is not None and 'module:pkg:test' in miss

    async def test_a_pytest_leg_that_ran_with_no_junit(self, docs_wire: NarrowGateWire) -> None:
        miss = remote_verdict_miss(docs_wire, dataclasses.replace(evidenced_verdict(docs_wire), case_timings=None))

        assert miss is not None and 'pkg' in miss and 'junit' in miss

    async def test_a_junit_table_of_skipped_cases_only(self, docs_wire: NarrowGateWire) -> None:
        skipped = _table(JunitCase('tests.test_guard', 'test_guard', 1.5, CaseOutcome.SKIPPED))

        miss = remote_verdict_miss(docs_wire, dataclasses.replace(evidenced_verdict(docs_wire), case_timings=skipped))
        assert miss is not None and 'pkg' in miss and 'executed' in miss

    async def test_a_red_of_another_plan(self, docs_wire: NarrowGateWire) -> None:
        # The red keeps the narrow resolution it was sent, so only plan identity can refuse it.
        plan = docs_wire.plan.to_dict()
        extra = {**plan, 'runs': [*plan['runs'], plan['runs'][-1]]}
        red = dataclasses.replace(evidenced_verdict(docs_wire, passed=False), plan=extra)
        assert red.narrow_gate is docs_wire.resolution

        miss = remote_verdict_miss(docs_wire, red)
        assert miss is not None and 'plan' in miss
