"""Event rows of the merge lane's requests and verifies, their payloads written by the producers' own code where one exists.

A plain module rather than conftest fixtures, the convention of
``main_probe_row_fixtures``: each test file imports it by bare name. A row is a
dict usable both as a ``merge_lane_throughput.load_events`` row and as an event
of conftest's ``make_runs_db``.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

import _checkout as _checkout
from orchestrator.merge_lane.batch_rule import Candidate, Kind, RateCounts, Rates, RulePlan
from orchestrator.merge_lane.batch_state import AloneReason, RowChange, read_change_row
from orchestrator.merge_lane.lineage_shadow import (
    CascadeDifference,
    ShadowFinding,
    ShadowRow,
    ShadowSite,
    merge_lineage_shadow_data,
)
from orchestrator.merge_lane.observation import ChainBuild, merge_observation_data
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember
from orchestrator.merge_lane.verify_cancellation import (
    VerifyCancel,
    VerifyCancelCause,
    VerifyDurationWindow,
    merge_verify_cancelled_data,
)
from orchestrator.merge_verify_facts import ChainDepthReason
from shared.merge_evidence import Check, CheckKind, Evidence, FailingChecks, VerdictFacts
from shared.run_events import EventType

Row = dict[str, Any]


def _row(event_type: EventType, at: datetime, task: str | None, data: Mapping[str, Any]) -> Row:
    return {'event_type': event_type.value, 'timestamp': at.isoformat(), 'task_id': task, 'data': dict(data)}


def queued(task: str, request: str, at: datetime) -> Row:
    return _row(EventType.merge_queued, at, task, {'branch': task, 'request_id': request, 'queue_depth': 1})


def finalized(task: str, request: str, at: datetime, state: str = 'done') -> Row:
    return _row(EventType.merge_finalized, at, task, {'branch': task, 'request_id': request, 'state': state})


def verified(
    task: str, requests: Sequence[str], end: datetime, secs: float, *,
    passed: bool = True, runner: str = 'local', merge_sha: str = 'c0' * 20, available: int | None = None, **extra: Any,
) -> Row:
    """A completed verify of *requests*, owner first, that ran *secs* seconds and ended at *end*.

    The batch rule sized it from *available* requests; None is a dispatch the rule was not asked about.
    """
    sized = None if available is None else ChainDepthReason.cost_rule(pass_estimate=0.9, queue_depth=available)
    return _row(EventType.merge_verify, end, task, {
        'runner': runner, 'merge_sha': merge_sha, 'passed': passed, 'duration_ms': round(secs * 1000),
        'chain_request_ids': list(requests), 'chain_depth_reason': None if sized is None else sized.wire(), **extra,
    })


def cancelled(
    task: str, end: datetime, secs: float | None, cause: VerifyCancelCause, *,
    host: str | None = 'local', batch_size: int | None = 1,
) -> Row:
    """A verify of *task* cancelled at *end* after *secs* seconds, or with no recorded start when *secs* is None."""
    cancel = VerifyCancel(cause, started_at=None if secs is None else 0.0, host=host, batch_size=batch_size)
    return _row(
        EventType.merge_verify_cancelled, end, task,
        merge_verify_cancelled_data(cancel, now=secs or 0.0, window=VerifyDurationWindow(maxlen=1)),
    )


def lease(host: str, task: str, request: str, activity: str = 'verifying') -> Row:
    return {'host': host, 'task_id': task, 'request_id': request, 'activity': activity}


def heartbeat(at: datetime, leases: Sequence[Row]) -> Row:
    return _row(EventType.merge_heartbeat, at, None, {'depth': len(leases), 'occupancy': {'leases': list(leases)}})


def cascade(task: str, request: str, at: datetime, *, running: bool, elapsed_secs: float | None) -> Row:
    """The lineage shadow's row of a cascade that tore down *request*'s verify, which held none of the failed commits.

    *elapsed_secs* runs from the entry's start to the cascade, None when it never started.
    """
    body = CascadeDifference('mr-head', ('dead' * 10,), request, task, running, elapsed_secs)
    row = ShadowRow(ShadowSite.CASCADE, ShadowFinding.DIFFERENCE, at.timestamp(), body)
    return _row(EventType.merge_lineage_shadow, at, None, merge_lineage_shadow_data(row))


def plan_of(kinds: Mapping[str, Kind]) -> RulePlan:
    """A batch rule's plan of the requests of *kinds*, front first."""
    return RulePlan(
        members=tuple(Candidate(request, kind) for request, kind in kinds.items()),
        pass_chance=0.9, cost=1.0, converged=True, scanning=True,
        rates=Rates(0.14, 0.01, 0.15, 0.05, n=RateCounts(0, 0, 0, 0)),
    )


def tree_of(requests: Sequence[str], merge_commit: str) -> TestedTree:
    """*requests* merged onto main one after another, the last of them at *merge_commit*."""
    commits = [*(f'{request}-merged' for request in requests[:-1]), merge_commit]
    return TestedTree(base_commit='main0' * 8, root_commit='main0' * 8, members=tuple(
        TreeMember(request, f'task-of-{request}', commit, tip=f'{request}-tip', own=True)
        for request, commit in zip(requests, commits, strict=True)
    ))


def observation_id_of(merge_commit: str) -> str:
    return f'obs-{merge_commit}'


def sent_alone(
    requests: Sequence[str], at: datetime, *, red_commit: str, reason: AloneReason = AloneReason.UNSCANNABLE,
) -> Row:
    """The merge_batch_state row that sends the red batch of *red_commit* to verify its members alone."""
    data = {
        'change': RowChange.ALONE.value, 'request_ids': list(requests), 'red_set': observation_id_of(red_commit),
        'reason': reason.value, 'scanning': False,
    }
    assert read_change_row(data).change is RowChange.ALONE
    return _row(EventType.merge_batch_state, at, None, data)


def made_new_again(requests: Sequence[str], at: datetime, *, red_commit: str) -> Row:
    """The merge_batch_state row that the fallback of *red_commit*'s red batch writes for its cleared members."""
    data = {
        'change': RowChange.UNCLEARED.value, 'request_ids': list(requests), 'red_set': observation_id_of(red_commit),
        'scanning': False,
    }
    assert read_change_row(data).change is RowChange.UNCLEARED
    return _row(EventType.merge_batch_state, at, None, data)


def observed(
    requests: Sequence[str], at: datetime, *, merge_commit: str, red: bool = False, plan: RulePlan | None = None,
) -> Row:
    """The merge_observation of a batch verified at *merge_commit*."""
    failing = FailingChecks((Check(CheckKind.TEST, None, 'tests/test_a.py::test_a'),), complete=True, blocker=None)
    facts = VerdictFacts(
        Evidence.RED if red else Evidence.PASS, None, failing if red else None, duration_secs=60.0, host='local',
    )
    return _row(EventType.merge_observation, at, f'task-of-{requests[0]}', merge_observation_data(
        observation_id=observation_id_of(merge_commit), request_id=requests[0], merge_commit=merge_commit,
        tree=tree_of(requests, merge_commit), facts=facts, rule_plan=plan,
        chain_build=ChainBuild(reserved=len(requests), built=len(requests), truncated_reason=None),
    ))
