"""The typed dispatch facts a ``merge_verify`` row carries, and the reason a land-time
trust anchor records in the per-test outcome store.

Rationale: ``plans/merge-lane-policy-prd.md`` D10.
"""
from __future__ import annotations

import dataclasses
import typing
from collections.abc import Collection, Mapping
from enum import StrEnum
from typing import Literal, TypeAlias


class RunnerReason(StrEnum):
    """Why a merge verify ran on the host it ran on."""

    #: A remote-first policy took a free remote.
    PREFER_REMOTE_FREE = 'prefer_remote_free'
    #: Fell to local because a remote was busy.
    REMOTE_BUSY = 'remote_busy'
    #: Fell to local because every remote was quarantined or PARKED.
    REMOTE_QUARANTINED = 'remote_quarantined'
    #: Local by rule: no remote configured, or a local-only caller
    #: (shadow, history leg, leaseless gate).
    LOCAL_ONLY_RULE = 'local_only_rule'
    #: A docs-class main delta's check on the remote the parked head holds
    #: (task 14033).  Before task 8525 it also named the gate's full
    #: re-verify, which is now a dispatch of the rebased head.
    GATE_ON_HEAD_HOST = 'gate_on_head_host'
    #: An in-place retry on the host attempt 0 held.
    RETRY_HELD_HOST = 'retry_held_host'
    #: Policy ``prefer_local`` took the free local host.
    PREFER_LOCAL_FREE = 'prefer_local_free'
    #: Policy ``prefer_local`` overflowed to a remote.
    LOCAL_BUSY = 'local_busy'
    #: Policy ``local_last_resort``: no remote had been within reach for the
    #: whole grace period.
    LOCAL_LAST_RESORT = 'local_last_resort'
    #: The land-time local trust anchor re-verifying a remote green (task
    #: 2822).  Recorded in the per-test outcome store, never on a
    #: merge_verify row.
    CROSS_CHECK = 'cross_check'
    #: A drift check's leg run, re-runs included (task 8927).  Like
    #: CROSS_CHECK, recorded in the per-test outcome store and never on a
    #: merge_verify row.
    DRIFT_CHECK = 'drift_check'


class BaseRelation(StrEnum):
    """What the verified merge commit was built on."""

    #: The current tip of main.
    MAIN = 'main'
    #: An in-flight predecessor's merge commit.
    STACKED = 'stacked'
    #: An in-flight head's gate-rebased commit.
    REBASED_HEAD = 'rebased_head'
    #: A commit main contains, behind its tip.
    OLDER_MAIN = 'older_main'
    #: A commit main does not contain, on no in-flight frontier entry.
    UNLANDED = 'unlanded'
    #: Neither main's tip nor anything on the in-flight frontier.
    #: Historical: written before task 9482 split it into OLDER_MAIN and
    #: UNLANDED, never produced now.
    STALE = 'stale'


class RemergeReason(StrEnum):
    """What an item is built on and why (plans/merge-lane-policy-prd.md D1, §6)."""

    LIVE_TIP = 'live_tip'
    NO_TIP = 'no_tip'
    TIP_DEAD = 'tip_dead'
    TIP_VACATED = 'tip_vacated'
    TIP_VERIFY_DEAD = 'tip_verify_dead'
    NO_PERMIT = 'no_permit'


class ChainDepthBasis(StrEnum):
    """What a verify's batch size was chosen from."""

    #: The batch rule of plans/merge-pool-batches-prd.md 6.5 sized the batch.
    COST_RULE = 'cost_rule'


@dataclasses.dataclass(frozen=True)
class ChainDepthReason:
    """Why one dispatch verified the batch it did.

    *pass_estimate* is the per-item pass chance the rule sized at;
    *queue_depth* counts the dispatching request and the chainable ones
    queued behind it. The wire form keeps a ``row`` key, always null, which
    the retired depth table filled (plans/merge-pool-batches-prd.md 6.5 Recorded).
    """

    basis: ChainDepthBasis
    pass_estimate: float
    queue_depth: int

    @classmethod
    def cost_rule(cls, *, pass_estimate: float, queue_depth: int) -> ChainDepthReason:
        """The batch rule sized the batch at a per-item *pass_estimate*."""
        return cls(basis=ChainDepthBasis.COST_RULE, pass_estimate=pass_estimate, queue_depth=queue_depth)

    def wire(self) -> dict[str, object]:
        return {
            'basis': self.basis.value,
            'pass_estimate': self.pass_estimate,
            'row': None,
            'queue_depth': self.queue_depth,
        }


@dataclasses.dataclass(frozen=True)
class ChainMembers:
    """The requests one verify covers, as built: the dispatching one, then its chain links."""

    request_ids: tuple[str, ...]
    task_ids: tuple[str, ...]

    def event_fields(self) -> dict[str, list[str]]:
        return {
            'chain_request_ids': list(self.request_ids),
            'chain_task_ids': list(self.task_ids),
        }


ChainTruncationReason: TypeAlias = Literal[
    'conflict', 'train_request', 'stacked_on_unlanded_base', 'already_merged',
    'merge_error', 'lane_base_mismatch', 'screen_failed',
]
CHAIN_TRUNCATION_REASONS: frozenset[str] = frozenset(typing.get_args(ChainTruncationReason))
CHAIN_FAULT_REASONS: frozenset[ChainTruncationReason] = frozenset(
    {'merge_error', 'lane_base_mismatch'},
)


class ChainTruncationViolation(ValueError):
    """A chain truncation missing its reason or its task, or naming an unknown reason; the message names both values."""


@dataclasses.dataclass(frozen=True)
class ChainTruncation:
    """Where a chain build stopped short of the links it was handed, and why."""

    reason: ChainTruncationReason
    at_task_id: str

    def __post_init__(self) -> None:
        if self.reason not in CHAIN_TRUNCATION_REASONS or not self.at_task_id:
            raise ChainTruncationViolation(
                f'known_reason_and_task: a truncation names a known reason and the '
                f'first request left out (reason={self.reason!r}, at_task_id={self.at_task_id!r})'
            )

    @classmethod
    def of(
        cls, reason: ChainTruncationReason | None, at_task_id: str | None,
    ) -> ChainTruncation | None:
        """The truncation a build reported as *reason* at *at_task_id*; None when it reported none."""
        if reason is None and at_task_id is None:
            return None
        if reason is None or at_task_id is None:
            raise ChainTruncationViolation(
                f'truncated_together: a chain build names its truncation reason and the '
                f'first request it left out together (reason={reason!r}, at_task_id={at_task_id!r})'
            )
        return cls(reason, at_task_id)

    def event_fields(self) -> dict[str, str]:
        return {'chain_truncated_reason': self.reason, 'chain_truncated_at': self.at_task_id}


@dataclasses.dataclass(frozen=True)
class MergeVerifyDispatchFacts:
    """The allocation decision and base a single verify dispatch ran under,
    the requests it covers, why the deep policy chose its depth, and which
    base decision the dispatch ran under.

    The two ``chain_*`` member keys are written only when *members* is known.
    ``chain_depth_reason`` and ``anchor_reason`` are always written, null when
    the dispatch never consulted the deep policy or the base policy.
    ``chain_truncated_reason`` and ``chain_truncated_at`` are always written,
    null unless the verify ran on a built chain that stopped short.
    ``chain_id`` is always written, null on a verify that is not a merge-chain
    round's tip (shared/src/shared/merge_chain.py, task 10759).
    """

    runner_reason: RunnerReason | None = None
    base_relation: BaseRelation | None = None
    members: ChainMembers | None = None
    chain_depth_reason: ChainDepthReason | None = None
    anchor_reason: RemergeReason | None = None
    truncation: ChainTruncation | None = None
    chain_id: str | None = None

    def event_fields(self) -> dict[str, object]:
        return {
            'runner_reason': _wire(self.runner_reason),
            'base_relation': _wire(self.base_relation),
            'chain_depth_reason': (
                None if self.chain_depth_reason is None else self.chain_depth_reason.wire()
            ),
            'anchor_reason': _wire(self.anchor_reason),
            **_truncation_fields(self.truncation),
            **_member_fields(self.members),
            'chain_id': self.chain_id,
        }

    def covering(self, members: ChainMembers) -> MergeVerifyDispatchFacts:
        return dataclasses.replace(self, members=members)

    def with_chain_depth_reason(self, reason: ChainDepthReason | None) -> MergeVerifyDispatchFacts:
        return dataclasses.replace(self, chain_depth_reason=reason)

    def with_anchor_reason(self, reason: RemergeReason | None) -> MergeVerifyDispatchFacts:
        return dataclasses.replace(self, anchor_reason=reason)

    def truncated_by(self, truncation: ChainTruncation | None) -> MergeVerifyDispatchFacts:
        return dataclasses.replace(self, truncation=truncation)

    def with_chain_id(self, chain_id: str | None) -> MergeVerifyDispatchFacts:
        return dataclasses.replace(self, chain_id=chain_id)

    def as_retry(self) -> MergeVerifyDispatchFacts:
        return dataclasses.replace(self, runner_reason=RunnerReason.RETRY_HELD_HOST)

    @classmethod
    def local_only(cls) -> MergeVerifyDispatchFacts:
        return cls(runner_reason=RunnerReason.LOCAL_ONLY_RULE)


def _wire(member: StrEnum | None) -> str | None:
    return None if member is None else member.value


def _member_fields(members: ChainMembers | None) -> dict[str, list[str]]:
    return {} if members is None else members.event_fields()


def _truncation_fields(truncation: ChainTruncation | None) -> Mapping[str, str | None]:
    if truncation is None:
        return {'chain_truncated_reason': None, 'chain_truncated_at': None}
    return truncation.event_fields()


def classify_base_relation(
    base_sha: str,
    *,
    main_sha: str | None,
    base_landed: bool | None,
    stacked_on: Collection[str],
    rebased_heads: Collection[str],
) -> BaseRelation | None:
    """Relate *base_sha* to main and the in-flight frontier.

    *base_landed* is the dispatch's own answer to "does main contain the
    base?" (``None`` when it could not be decided). ``None`` when the base is
    neither main's tip nor a frontier commit and main could not be read or
    landedness was undecided: the relation is unknown.
    """
    base = base_sha.strip()
    if main_sha is not None and base == main_sha.strip():
        return BaseRelation.MAIN
    if base in {sha.strip() for sha in rebased_heads}:
        return BaseRelation.REBASED_HEAD
    if base in {sha.strip() for sha in stacked_on}:
        return BaseRelation.STACKED
    if main_sha is None or base_landed is None:
        return None
    return BaseRelation.OLDER_MAIN if base_landed else BaseRelation.UNLANDED
