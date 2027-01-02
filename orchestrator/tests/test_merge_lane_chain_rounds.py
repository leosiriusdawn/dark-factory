"""The merge-chain round ledger, through its public API (plans/merge-chain-visibility-prd.md §8.1).

``ChainRounds`` mints a round when a deep chain is planned, notes what the
round built, landed and observed, and settles it once from a ``ChainEnd``.
Every record it writes decodes with shared.merge_chain; nothing it does
raises (D16).
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from pathlib import Path
from typing import Any

import pytest
from _merge_lane_fakes import FakeClock, lane_scene_config
from _merge_worker_drive import make_merge_request
from shared.merge_chain import (
    ChainFault,
    ChainOutcome,
    ChainRecordRejected,
    ChainRoundSettled,
    ChainRoundStarted,
    ChainStop,
    MemberFinal,
    MemberKind,
    audit_round_records,
)
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    NoEvidence,
    VerdictFacts,
)

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.merge_lane.batch_rule import Candidate, Kind, RateCounts, Rates, RulePlan
from orchestrator.merge_lane.chain_rounds import ChainEnd, ChainRounds
from orchestrator.merge_lane.pipeline_items import ChainPlan, ChainResult
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.verify_cancellation import VerifyCancelCause
from orchestrator.merge_lane.vouching_verdict import VouchingVerdict
from orchestrator.verify import merge_verify_command_budget_secs

_RETRY_VERIFIES = 3
_LEDGER_LOGGER = 'orchestrator.merge_lane.chain_rounds'


class RecordingSink:
    """Keeps every ``(event_type, task_id, data)`` the ledger writes."""

    def __init__(self) -> None:
        self.calls: list[tuple[EventType, str | None, dict[str, Any]]] = []

    def __call__(self, event_type: EventType, task_id: str | None, data: dict[str, Any]) -> None:
        self.calls.append((event_type, task_id, data))

    def of(self, event_type: EventType) -> list[tuple[str | None, dict[str, Any]]]:
        return [(task_id, data) for kind, task_id, data in self.calls if kind is event_type]

    def started(self) -> list[ChainRoundStarted]:
        return [ChainRoundStarted.from_event_data(d) for _, d in self.of(EventType.merge_chain_round_started)]

    def settled(self) -> list[ChainRoundSettled]:
        return [ChainRoundSettled.from_event_data(d) for _, d in self.of(EventType.merge_chain_round_settled)]

    def rejected(self) -> list[ChainRecordRejected]:
        return [
            ChainRecordRejected.from_event_data(d) for _, d in self.of(EventType.merge_chain_record_rejected)
        ]


class RaisingSink:
    def __call__(self, event_type: EventType, task_id: str | None, data: dict[str, Any]) -> None:
        raise OSError('disk gone')


@dataclasses.dataclass
class Round:
    sink: RecordingSink
    clock: FakeClock
    ledger: ChainRounds
    config: OrchestratorConfig
    owner: MergeRequest
    links: tuple[MergeRequest, ...]
    plan: ChainPlan
    rule_plan: RulePlan

    @property
    def ids(self) -> list[str]:
        return [self.owner.request_id, *(link.request_id for link in self.links)]


def _rule_plan(*members: tuple[str, Kind]) -> RulePlan:
    counts = RateCounts(defect_rate=0, cleared_defect_rate=0, unscannable_share=0, scan_tree_cost=0)
    return RulePlan(
        members=tuple(Candidate(rid, kind) for rid, kind in members),
        pass_chance=1.0,
        cost=1.0,
        converged=True,
        scanning=False,
        rates=Rates(defect_rate=0, cleared_defect_rate=0, unscannable_share=0, scan_tree_cost=0, n=counts),
    )


@pytest.fixture
def scene(tmp_path: Path) -> Round:
    config = lane_scene_config(tmp_path, GitConfig())
    owner, *links = (
        make_merge_request(f't-{i}', f'{config.git.branch_prefix}t-{i}', tmp_path / f't-{i}', config)
        for i in range(4)
    )
    kinds = [Kind.NEW, Kind.NEW, Kind.CLEARED, Kind.NEW]
    rule_plan = _rule_plan(*((r.request_id, k) for r, k in zip([owner, *links], kinds, strict=True)))
    sink, clock = RecordingSink(), FakeClock(time=1_000.0)
    return Round(
        sink=sink,
        clock=clock,
        ledger=ChainRounds(sink, clock, retry_verifies=_RETRY_VERIFIES),
        config=config,
        owner=owner,
        links=tuple(links),
        plan=ChainPlan(links=tuple(links), base='b' * 40, verify_is_local=True),
        rule_plan=rule_plan,
    )


def _mint(scene: Round) -> str:
    chain_id = scene.ledger.mint(scene.owner, scene.plan, scene.rule_plan)
    assert chain_id is not None
    return chain_id


def _mint_over_cut_links(scene: Round) -> str:
    """A second round, owned by t-2 with link t-3: both planned by the first round."""
    _, owner, link = scene.links
    plan = ChainPlan(links=(link,), base='c' * 40, verify_is_local=True)
    rule_plan = _rule_plan((owner.request_id, Kind.CLEARED), (link.request_id, Kind.NEW))
    chain_id = scene.ledger.mint(owner, plan, rule_plan)
    assert chain_id is not None
    return chain_id


def _round_id(scene: Round, request_id: str) -> str | None:
    found = scene.ledger.round_of(request_id)
    return None if found is None else found.chain_id


def _chain(scene: Round, built_links: int, truncated_reason: Any = None) -> ChainResult:
    links = scene.links[:built_links]
    return ChainResult(
        links=[(link.task_id, f'm{i}') for i, link in enumerate(links)],
        tip='t' * 40,
        truncated_at=None if built_links == len(scene.links) else scene.links[built_links].task_id,
        truncated_reason=truncated_reason,
        link_request_ids=tuple(link.request_id for link in links),
    )


def _finals(settled: ChainRoundSettled) -> list[MemberFinal]:
    return [final.final for final in settled.finals]


def _red() -> VerdictFacts:
    failing = FailingChecks((Check(CheckKind.TEST, None, 'tests/test_a.py::test_x'),), True, None)
    return VerdictFacts(Evidence.RED, None, failing, 1.0, 'host-a')


def _settle(scene: Round, end: ChainEnd, *, built_links: int | None = 3) -> ChainRoundSettled:
    chain_id = _mint(scene)
    if built_links is not None:
        scene.ledger.note_built(chain_id, _chain(scene, built_links))
    assert scene.ledger.settle(chain_id, end)
    (settled,) = scene.sink.settled()
    return settled


# --- mint ---------------------------------------------------------------------


def test_mint_writes_one_started_record_on_the_owner(scene: Round) -> None:
    chain_id = _mint(scene)
    assert chain_id.startswith('ch-')
    ((task_id, _),) = scene.sink.of(EventType.merge_chain_round_started)
    assert task_id == scene.owner.task_id
    (started,) = scene.sink.started()
    assert started.chain_id == chain_id
    assert started.owner.request_id == scene.owner.request_id
    assert [m.request_id for m in started.members] == scene.ids
    assert [m.task_id for m in started.members] == ['t-0', 't-1', 't-2', 't-3']
    assert [m.kind for m in started.members] == [
        MemberKind.NEW, MemberKind.NEW, MemberKind.CLEARED, MemberKind.NEW,
    ]


def test_mint_deadlines_follow_the_build_and_verify_budgets(scene: Round) -> None:
    _mint(scene)
    (started,) = scene.sink.started()
    budget = merge_verify_command_budget_secs(scene.config, scene.owner.module_configs)
    tip = 1_000.0 + scene.config.merge_deep.chain_build_timeout_secs + budget
    assert started.tip_budget_deadline_ts == pytest.approx(tip)
    assert started.lifetime_deadline_ts == pytest.approx(tip + _RETRY_VERIFIES * budget)


def test_mint_of_a_member_the_rule_did_not_plan_is_rejected(
    scene: Round, caplog: pytest.LogCaptureFixture
) -> None:
    rule_plan = _rule_plan(*((rid, Kind.NEW) for rid in scene.ids[:3]))
    with caplog.at_level(logging.WARNING, logger=_LEDGER_LOGGER):
        assert scene.ledger.mint(scene.owner, scene.plan, rule_plan) is None
    assert scene.sink.started() == []
    (rejected,) = scene.sink.rejected()
    assert rejected.record_type == 'merge_chain_round_started'
    assert rejected.field == 'members'
    assert rejected.value == scene.links[2].request_id
    assert any(r.levelno == logging.WARNING for r in caplog.records)


def test_mint_whose_budget_cannot_be_computed_is_rejected(
    scene: Round, caplog: pytest.LogCaptureFixture
) -> None:
    broken = dataclasses.replace(scene.owner, config=None)
    with caplog.at_level(logging.WARNING, logger=_LEDGER_LOGGER):
        assert scene.ledger.mint(broken, scene.plan, scene.rule_plan) is None
    assert scene.sink.started() == []
    (rejected,) = scene.sink.rejected()
    assert rejected.field
    assert rejected.value
    assert any(r.levelno == logging.WARNING for r in caplog.records)


# --- settle from the round state ------------------------------------------------


def test_build_declined_marks_every_member_not_built(scene: Round) -> None:
    settled = _settle(scene, ChainEnd.build_declined(), built_links=None)
    assert settled.outcome is ChainOutcome.BUILD_DECLINED
    assert settled.built is None
    assert _finals(settled) == [MemberFinal.NOT_BUILT] * 4


def test_built_and_truncation_come_from_the_chain(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 2, truncated_reason='conflict'))
    scene.ledger.settle(chain_id, ChainEnd.cancelled(VerifyCancelCause.NO_PROGRESS, owner_final=MemberFinal.BLOCKED))
    (settled,) = scene.sink.settled()
    assert settled.built == 3
    assert settled.truncated_reason == 'conflict'
    assert _finals(settled) == [
        MemberFinal.BLOCKED, MemberFinal.RESTORED, MemberFinal.RESTORED, MemberFinal.NOT_BUILT,
    ]


def test_a_walk_stopped_short_lands_a_prefix(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    scene.ledger.note_member_landed(chain_id, scene.owner.request_id)
    scene.ledger.note_member_landed(chain_id, scene.links[0].request_id)
    scene.ledger.settle(chain_id, ChainEnd.walked(ChainStop.CAS_NOT_ADVANCED))
    (settled,) = scene.sink.settled()
    assert settled.outcome is ChainOutcome.LANDED_PREFIX
    assert settled.landed == 2
    assert settled.stop is ChainStop.CAS_NOT_ADVANCED
    assert _finals(settled) == [
        MemberFinal.LANDED, MemberFinal.LANDED, MemberFinal.RESTORED, MemberFinal.RESTORED,
    ]


def test_a_whole_walk_lands_whole_with_its_voucher(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    for rid in scene.ids:
        scene.ledger.note_member_landed(chain_id, rid)
    scene.ledger.note_vouched_by(chain_id, _verdict_of('r-x'))
    scene.ledger.settle(chain_id, ChainEnd.walked(None))
    (settled,) = scene.sink.settled()
    assert settled.outcome is ChainOutcome.LANDED_WHOLE
    assert (settled.built, settled.landed, settled.stop) == (4, 4, None)
    assert settled.vouched_by == 'r-x'
    assert _finals(settled) == [MemberFinal.LANDED] * 4


def test_a_round_landing_on_its_own_verify_has_no_voucher(scene: Round) -> None:
    chain_id = _noted_green_tip(scene)
    scene.ledger.note_vouched_by(chain_id, _verdict_of(scene.owner.request_id))
    scene.ledger.note_member_landed(chain_id, scene.owner.request_id)
    scene.ledger.settle(chain_id, ChainEnd.walked(ChainStop.CAS_NOT_ADVANCED))
    (settled,) = scene.sink.settled()
    assert (settled.landed, settled.vouched_by) == (1, None)


def test_a_vouched_round_that_landed_nothing_has_no_voucher(scene: Round) -> None:
    chain_id = _noted_green_tip(scene)
    scene.ledger.note_vouched_by(chain_id, _verdict_of('r-x'))
    scene.ledger.settle(chain_id, ChainEnd.head_not_landed(ChainFault.CAS_EXHAUSTED))
    (settled,) = scene.sink.settled()
    assert (settled.landed, settled.vouched_by) == (0, None)


def test_the_tip_settle_carries_the_noted_observation(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    scene.ledger.note_verdict(chain_id, 'obs-1')
    scene.ledger.settle(chain_id, ChainEnd.of_tip(_red()))
    (settled,) = scene.sink.settled()
    assert settled.outcome is ChainOutcome.TIP_RED
    assert settled.observation_id == 'obs-1'
    assert _finals(settled) == [MemberFinal.RESTORED] * 4


def test_a_red_gate_blocks_the_owner_and_keeps_the_tips_observation(scene: Round) -> None:
    """H16: the owner's rebased tree went red at its gate, after the tip passed."""
    chain_id = _noted_green_tip(scene)
    assert scene.ledger.settle(chain_id, ChainEnd.head_not_landed(ChainFault.GATE_RED))
    (settled,) = scene.sink.settled()
    assert (settled.outcome, settled.fault, settled.landed) == (
        ChainOutcome.HEAD_NOT_LANDED, ChainFault.GATE_RED, 0,
    )
    assert settled.observation_id == 'obs-1'
    assert _finals(settled) == [MemberFinal.BLOCKED, *[MemberFinal.RESTORED] * 3]


def test_a_round_parked_on_its_gate_past_its_tip_budget_stays_open_and_audits_clean(scene: Round) -> None:
    """H16: a parked owner leaves its round unsettled for as long as its gate runs."""
    chain_id = _noted_green_tip(scene)
    (started,) = scene.sink.started()
    scene.clock.time = started.tip_budget_deadline_ts + 1.0

    assert scene.sink.settled() == []
    assert scene.ledger.round_of(scene.owner.request_id) == started
    started_row = _row(1, scene.owner.task_id, started.to_event_data())
    tip_verify_row = _row(2, scene.owner.task_id, {'chain_id': chain_id, 'chain_items': 4})
    audit = audit_round_records(
        started=[started_row], settled=[], rejected=[], merge_verify=[tip_verify_row], merge_finalized=[],
    )
    assert audit.ok, audit
    assert (audit.started, audit.settled, audit.undecodable) == (1, 0, 0)


def test_a_verdict_voided_at_adoption_restores_every_built_member(scene: Round) -> None:
    """H11: a green tip thrown away because a base it was built on died."""
    chain_id = _noted_green_tip(scene)
    assert scene.ledger.settle(chain_id, ChainEnd.voided())
    (settled,) = scene.sink.settled()
    assert (settled.outcome, settled.built, settled.landed) == (ChainOutcome.VOIDED_AT_ADOPTION, 4, 0)
    assert settled.observation_id == 'obs-1'
    assert _finals(settled) == [MemberFinal.RESTORED] * 4


def _noted_green_tip(scene: Round) -> str:
    """A round whose every link built and whose tip verdict was observed as ``obs-1``."""
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    scene.ledger.note_verdict(chain_id, 'obs-1')
    return chain_id


def _verdict_of(request_id: str) -> VouchingVerdict:
    return VouchingVerdict(request_id=request_id, merge_sha='v' * 40, host='host-a')


def _row(row_id: int, task_id: str, data: dict[str, Any]) -> dict[str, Any]:
    return {'id': row_id, 'run_id': 'run-1', 'task_id': task_id, 'data': data}


# --- ChainEnd's exit mapping ------------------------------------------------------


def test_of_tip_maps_the_routed_evidence(scene: Round) -> None:
    assert ChainEnd.of_tip(_red()).outcome is ChainOutcome.TIP_RED
    timed_out = ChainEnd.of_tip(VerdictFacts(Evidence.NONE, NoEvidence.TIMED_OUT, None, 1.0, 'h'))
    assert (timed_out.outcome, timed_out.no_evidence) == (ChainOutcome.TIP_NO_EVIDENCE, NoEvidence.TIMED_OUT)
    lost = ChainEnd.of_tip(None)
    assert (lost.outcome, lost.no_evidence) == (ChainOutcome.TIP_NO_EVIDENCE, None)
    passed = ChainEnd.of_tip(VerdictFacts(Evidence.PASS, None, None, 1.0, 'h'))
    assert (passed.outcome, passed.fault) == (ChainOutcome.ABORTED, ChainFault.UNATTRIBUTED)


def test_a_tip_whose_facts_never_arrived_has_no_observation(scene: Round) -> None:
    settled = _settle(scene, ChainEnd.of_tip(None))
    assert settled.outcome is ChainOutcome.TIP_NO_EVIDENCE
    assert (settled.no_evidence, settled.observation_id) == (None, None)


def test_torn_down_maps_shutdown_and_cancellers() -> None:
    assert ChainEnd.torn_down(VerifyCancelCause.SHUTDOWN).outcome is ChainOutcome.SHUTDOWN
    cascade = ChainEnd.torn_down(VerifyCancelCause.CASCADE)
    assert (cascade.outcome, cascade.cancel_cause) == (ChainOutcome.CANCELLED, 'cascade')


def test_cancelled_owner_finals() -> None:
    assert ChainEnd.cancelled(VerifyCancelCause.ABANDONED).owner_final is MemberFinal.CANCELLED
    assert ChainEnd.cancelled(VerifyCancelCause.OPERATOR_HALT).owner_final is MemberFinal.RESTORED
    capped = ChainEnd.cancelled(VerifyCancelCause.NO_PROGRESS, owner_final=MemberFinal.BLOCKED)
    assert capped.owner_final is MemberFinal.BLOCKED


def test_head_not_landed_owner_finals() -> None:
    assert ChainEnd.head_not_landed(ChainFault.GATE_RED).owner_final is MemberFinal.BLOCKED
    assert ChainEnd.head_not_landed(ChainFault.CAS_EXHAUSTED).owner_final is MemberFinal.BLOCKED
    assert ChainEnd.head_not_landed(ChainFault.REBASED_AT_GATE).owner_final is MemberFinal.RESTORED


def test_interrupted_after_landing_is_a_prefix_cut_short(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    scene.ledger.note_member_landed(chain_id, scene.owner.request_id)
    scene.ledger.settle(chain_id, ChainEnd.interrupted(asyncio.CancelledError(), scene.owner, stopping=True))
    (settled,) = scene.sink.settled()
    assert (settled.outcome, settled.stop, settled.landed) == (
        ChainOutcome.LANDED_PREFIX, ChainStop.WALK_INTERRUPTED, 1,
    )


def test_interrupted_after_landing_names_the_verify_it_landed_on(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    scene.ledger.note_vouched_by(chain_id, _verdict_of('r-x'))
    scene.ledger.note_member_landed(chain_id, scene.owner.request_id)
    scene.ledger.settle(chain_id, ChainEnd.interrupted(RuntimeError('broke'), scene.owner, stopping=False))
    (settled,) = scene.sink.settled()
    assert (settled.stop, settled.vouched_by) == (ChainStop.WALK_INTERRUPTED, 'r-x')


def test_interrupted_after_landing_everything_is_whole(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 1))
    scene.ledger.note_member_landed(chain_id, scene.owner.request_id)
    scene.ledger.note_member_landed(chain_id, scene.links[0].request_id)
    scene.ledger.settle(chain_id, ChainEnd.interrupted(asyncio.CancelledError(), scene.owner, stopping=True))
    (settled,) = scene.sink.settled()
    assert (settled.outcome, settled.landed, settled.built) == (ChainOutcome.LANDED_WHOLE, 2, 2)


@pytest.mark.parametrize(
    ('exc', 'stopping', 'outcome', 'fault', 'owner_final'),
    [
        (RuntimeError('broke'), False, ChainOutcome.ABORTED, ChainFault.FINALIZE_RAISED, MemberFinal.BLOCKED),
        (RuntimeError('broke'), True, ChainOutcome.ABORTED, ChainFault.FINALIZE_RAISED, MemberFinal.BLOCKED),
        (asyncio.CancelledError(), False, ChainOutcome.ABORTED, ChainFault.FINALIZE_RAISED, MemberFinal.RESTORED),
        (asyncio.CancelledError(), True, ChainOutcome.SHUTDOWN, None, MemberFinal.RESTORED),
    ],
)
def test_interrupted_before_landing(
    scene: Round, exc: BaseException, stopping: bool, outcome: ChainOutcome, fault: ChainFault | None,
    owner_final: MemberFinal,
) -> None:
    settled = _settle(scene, ChainEnd.interrupted(exc, scene.owner, stopping=stopping))
    assert (settled.outcome, settled.fault, _finals(settled)[0]) == (outcome, fault, owner_final)


def test_an_interrupted_owner_its_waiter_cancelled_is_cancelled(scene: Round) -> None:
    scene.owner.result.cancel()
    settled = _settle(scene, ChainEnd.interrupted(RuntimeError('broke'), scene.owner, stopping=False))
    assert _finals(settled)[0] is MemberFinal.CANCELLED


def test_an_interrupted_owner_stop_already_resolved_is_restored(scene: Round) -> None:
    scene.owner.result.set_result(MergeOutcome('blocked', reason='shutdown'))
    settled = _settle(scene, ChainEnd.interrupted(RuntimeError('broke'), scene.owner, stopping=True))
    assert _finals(settled)[0] is MemberFinal.RESTORED


def test_unattributed_is_an_unattributed_abort(scene: Round) -> None:
    settled = _settle(scene, ChainEnd.unattributed())
    assert (settled.outcome, settled.fault) == (ChainOutcome.ABORTED, ChainFault.UNATTRIBUTED)


def test_a_cancelled_link_is_named(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    scene.ledger.note_member_landed(chain_id, scene.owner.request_id)
    scene.ledger.note_member_landed(chain_id, scene.links[0].request_id)
    link = scene.links[1].request_id
    scene.ledger.settle(chain_id, ChainEnd.walked(ChainStop.LINK_ABANDONED, cancelled_link=link))
    (settled,) = scene.sink.settled()
    assert _finals(settled) == [
        MemberFinal.LANDED, MemberFinal.LANDED, MemberFinal.CANCELLED, MemberFinal.RESTORED,
    ]


# --- latch, no-ops, lookup ----------------------------------------------------------


def test_the_first_settle_wins(scene: Round) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    assert scene.ledger.settle(chain_id, ChainEnd.of_tip(_red()))
    assert not scene.ledger.settle(chain_id, ChainEnd.cancelled(VerifyCancelCause.CASCADE))
    assert [s.outcome for s in scene.sink.settled()] == [ChainOutcome.TIP_RED]


@pytest.mark.parametrize('chain_id', [None, 'ch-unknown'])
def test_calls_on_no_round_are_no_ops(scene: Round, chain_id: str | None) -> None:
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    scene.ledger.note_member_landed(chain_id, scene.owner.request_id)
    scene.ledger.note_verdict(chain_id, 'obs-1')
    scene.ledger.note_vouched_by(chain_id, _verdict_of('r-x'))
    assert not scene.ledger.settle(chain_id, ChainEnd.unattributed())
    assert scene.sink.calls == []


def test_round_of_finds_the_open_round_by_any_member(scene: Round) -> None:
    chain_id = _mint(scene)
    for rid in scene.ids:
        found = scene.ledger.round_of(rid)
        assert found is not None and found.chain_id == chain_id
    assert scene.ledger.round_of('r-stranger') is None
    scene.ledger.settle(chain_id, ChainEnd.build_declined())
    assert scene.ledger.round_of(scene.owner.request_id) is None


@pytest.mark.defect('review:10759:369c29484e8b')
def test_round_of_is_the_newest_open_round_of_a_link_cut_from_an_older_one(scene: Round) -> None:
    owner, kept, cut, also_cut = scene.ids
    first = _mint(scene)
    scene.ledger.note_built(first, _chain(scene, 1, truncated_reason='screen_failed'))
    second = _mint_over_cut_links(scene)
    assert [_round_id(scene, rid) for rid in (cut, also_cut)] == [second, second]
    assert [_round_id(scene, rid) for rid in (owner, kept)] == [first, first]
    scene.ledger.settle(second, ChainEnd.build_declined())
    assert _round_id(scene, cut) == first


def test_chain_id_owned_by_names_only_a_round_the_request_owns(scene: Round) -> None:
    owner, _, cut, _ = scene.ids
    first = _mint(scene)
    assert scene.ledger.chain_id_owned_by(owner) == first
    assert scene.ledger.chain_id_owned_by(cut) is None
    assert scene.ledger.chain_id_owned_by('r-stranger') is None
    second = _mint_over_cut_links(scene)
    assert scene.ledger.chain_id_owned_by(cut) == second
    scene.ledger.settle(second, ChainEnd.of_tip(None))
    assert scene.ledger.chain_id_owned_by(cut) is None


def test_chain_id_owned_by_is_none_when_the_owner_s_mint_was_rejected(scene: Round) -> None:
    _mint(scene)
    _, owner, link = scene.links
    plan = ChainPlan(links=(link,), base='c' * 40, verify_is_local=True)
    assert scene.ledger.mint(owner, plan, None) is None
    assert scene.ledger.chain_id_owned_by(owner.request_id) is None


def test_settle_open_for_shutdown_spares_finalizing_rounds(scene: Round, tmp_path: Path) -> None:
    round_a = _mint(scene)
    other = [
        make_merge_request(f'u-{i}', f'{scene.config.git.branch_prefix}u-{i}', tmp_path / f'u-{i}', scene.config)
        for i in range(2)
    ]
    plan_b = ChainPlan(links=(other[1],), base='c' * 40, verify_is_local=True)
    rule_b = _rule_plan(*((r.request_id, Kind.NEW) for r in other))
    round_b = scene.ledger.mint(other[0], plan_b, rule_b)
    assert round_b is not None
    scene.ledger.settle_open_for_shutdown(finalizing=frozenset({other[0].request_id}))
    (settled,) = scene.sink.settled()
    assert (settled.chain_id, settled.outcome) == (round_a, ChainOutcome.SHUTDOWN)
    found = scene.ledger.round_of(other[0].request_id)
    assert found is not None and found.chain_id == round_b


def test_open_rounds_are_bounded_by_their_settles(scene: Round) -> None:
    chain_ids = [_mint(scene) for _ in range(3)]
    assert scene.ledger.open_rounds == 3
    for chain_id in chain_ids:
        scene.ledger.settle(chain_id, ChainEnd.build_declined())
    assert scene.ledger.open_rounds == 0


# --- H20, the unit half: nothing raises -----------------------------------------------


def test_an_inconsistent_end_is_rejected_and_closes_the_round(
    scene: Round, caplog: pytest.LogCaptureFixture
) -> None:
    chain_id = _mint(scene)
    scene.ledger.note_built(chain_id, _chain(scene, 3))
    with caplog.at_level(logging.WARNING, logger=_LEDGER_LOGGER):
        scene.ledger.settle(chain_id, ChainEnd.walked(ChainStop.LINK_RAISED))
    assert scene.sink.settled() == []
    (rejected,) = scene.sink.rejected()
    assert (rejected.record_type, rejected.chain_id) == ('merge_chain_round_settled', chain_id)
    assert rejected.field == 'landed'
    assert rejected.value == '0'
    assert any(r.levelno == logging.WARNING for r in caplog.records)
    assert scene.ledger.open_rounds == 0
    assert scene.ledger.round_of(scene.owner.request_id) is None


def test_a_raising_sink_never_raises_out_of_the_ledger(
    scene: Round, caplog: pytest.LogCaptureFixture
) -> None:
    ledger = ChainRounds(RaisingSink(), scene.clock, retry_verifies=_RETRY_VERIFIES)
    with caplog.at_level(logging.WARNING, logger=_LEDGER_LOGGER):
        assert ledger.mint(scene.owner, scene.plan, scene.rule_plan) is None
        ledger.note_built('ch-x', _chain(scene, 3))
        ledger.note_member_landed('ch-x', scene.owner.request_id)
        ledger.note_verdict('ch-x', 'obs-1')
        ledger.note_vouched_by('ch-x', _verdict_of('r-x'))
        ledger.settle('ch-x', ChainEnd.unattributed())
        ledger.settle_open_for_shutdown(finalizing=frozenset())
        assert ledger.round_of(scene.owner.request_id) is None
    assert any(r.levelno == logging.WARNING for r in caplog.records)
