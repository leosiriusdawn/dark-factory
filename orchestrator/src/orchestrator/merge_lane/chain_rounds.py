"""The merge lane's ledger of merge-chain rounds (plans/merge-chain-visibility-prd.md §8.1, β).

A round is minted when a dispatch plans a deep chain, and settled once at the
lane exit that ends it. ``ChainEnd`` is what a lane site hands the ledger:
its named constructors are the single home of the exit-to-end mapping. The
ledger derives the rest of the settled record from its own round state:
built, landed, finals, observation id and voucher.

The ledger is observability. It changes no pick, batch, hold or verify, and
none of its methods raises (D16). A record it cannot build or write becomes
a ``merge_chain_record_rejected`` row plus a WARNING. A round is closed
before its settle is built, so a rejected settle still closes it.
"""

from __future__ import annotations

import dataclasses
import logging
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any, Protocol

from shared.merge_chain import (
    ChainFault,
    ChainFinal,
    ChainMember,
    ChainOutcome,
    ChainRecordError,
    ChainRecordRejected,
    ChainRoundSettled,
    ChainRoundStarted,
    ChainStop,
    MemberFinal,
    MemberKind,
    check_settle_covers_round,
)
from shared.merge_evidence import Evidence, NoEvidence, VerdictFacts
from shared.run_events import EventType

from orchestrator.merge_lane.batch_rule import RulePlan
from orchestrator.merge_lane.observation import ChainBuild
from orchestrator.merge_lane.pipeline_items import ChainPlan, ChainResult
from orchestrator.merge_lane.types import MergeRequest
from orchestrator.merge_lane.verify_cancellation import VerifyCancelCause
from orchestrator.merge_lane.vouching_verdict import VouchingVerdict
from orchestrator.verify import merge_verify_command_budget_secs

logger = logging.getLogger(__name__)

ChainRecordSink = Callable[[EventType, str | None, dict[str, Any]], None]
"""Writes one record: ``(event_type, task_id, data)``."""

_STARTED = EventType.merge_chain_round_started
_SETTLED = EventType.merge_chain_round_settled
_BLOCKED_HEAD_FAULTS = frozenset({ChainFault.GATE_RED, ChainFault.CAS_EXHAUSTED})


class WallClock(Protocol):
    def now(self) -> float: ...


@dataclasses.dataclass(frozen=True)
class ChainEnd:
    """How a round ended, as the lane site that ended it knows it.

    A walk's end (outcome ``landed_prefix``) is resolved against what the
    round landed: whole when everything built landed, and ``unlanded`` when
    nothing did.
    """

    outcome: ChainOutcome
    stop: ChainStop | None = None
    cancel_cause: str | None = None
    fault: ChainFault | None = None
    no_evidence: NoEvidence | None = None
    owner_final: MemberFinal = MemberFinal.RESTORED
    cancelled_link: str | None = None
    unlanded: ChainEnd | None = None

    @classmethod
    def build_declined(cls) -> ChainEnd:
        return cls(ChainOutcome.BUILD_DECLINED)

    @classmethod
    def of_tip(cls, facts: VerdictFacts | None) -> ChainEnd:
        """The end of a tip verdict the lane did not adopt; a pass here is a lane fault."""
        if facts is None:
            return cls(ChainOutcome.TIP_NO_EVIDENCE)
        if facts.evidence is Evidence.RED:
            return cls(ChainOutcome.TIP_RED)
        if facts.evidence is Evidence.NONE and facts.no_evidence is not NoEvidence.TRIVIAL:
            return cls(ChainOutcome.TIP_NO_EVIDENCE, no_evidence=facts.no_evidence)
        return cls.unattributed()

    @classmethod
    def cancelled(cls, cause: VerifyCancelCause, *, owner_final: MemberFinal | None = None) -> ChainEnd:
        default = MemberFinal.CANCELLED if cause is VerifyCancelCause.ABANDONED else MemberFinal.RESTORED
        return cls(ChainOutcome.CANCELLED, cancel_cause=cause.value, owner_final=owner_final or default)

    @classmethod
    def torn_down(cls, cause: VerifyCancelCause) -> ChainEnd:
        if cause is VerifyCancelCause.SHUTDOWN:
            return cls(ChainOutcome.SHUTDOWN)
        return cls.cancelled(cause)

    @classmethod
    def aborted(cls, fault: ChainFault, *, owner_final: MemberFinal = MemberFinal.RESTORED) -> ChainEnd:
        return cls(ChainOutcome.ABORTED, fault=fault, owner_final=owner_final)

    @classmethod
    def head_not_landed(cls, fault: ChainFault) -> ChainEnd:
        owner_final = MemberFinal.BLOCKED if fault in _BLOCKED_HEAD_FAULTS else MemberFinal.RESTORED
        return cls(ChainOutcome.HEAD_NOT_LANDED, fault=fault, owner_final=owner_final)

    @classmethod
    def voided(cls) -> ChainEnd:
        return cls(ChainOutcome.VOIDED_AT_ADOPTION)

    @classmethod
    def walked(cls, stop: ChainStop | None, *, cancelled_link: str | None = None) -> ChainEnd:
        return cls(ChainOutcome.LANDED_PREFIX, stop=stop, cancelled_link=cancelled_link)

    @classmethod
    def interrupted(cls, exc: BaseException, owner: MergeRequest, *, stopping: bool) -> ChainEnd:
        """*owner*'s finalize cut off by *exc*: the walk so far, or, if nothing landed, a
        shutdown when a *stopping* lane cancelled it and a finalize fault otherwise.

        "Nothing landed" is what the lane knew. A cancel inside the owner's
        ``GitOps.advance_main``, after its CAS and before it answers, records
        landed 0 although main holds the owner.
        """
        if stopping and not isinstance(exc, Exception):
            unlanded = cls.torn_down(VerifyCancelCause.SHUTDOWN)
        else:
            unlanded = cls.aborted(ChainFault.FINALIZE_RAISED, owner_final=cls._final_after(exc, owner))
        return cls(ChainOutcome.LANDED_PREFIX, stop=ChainStop.WALK_INTERRUPTED, unlanded=unlanded)

    @staticmethod
    def _final_after(exc: BaseException, owner: MergeRequest) -> MemberFinal:
        """Where *exc* leaves an unlanded *owner*: the verifier loop blocks an unresolved one on
        any error but a cancel; one stop() already resolved is re-enqueued on the next boot."""
        if owner.result.cancelled():
            return MemberFinal.CANCELLED
        if isinstance(exc, Exception) and not owner.result.done():
            return MemberFinal.BLOCKED
        return MemberFinal.RESTORED

    @classmethod
    def unattributed(cls) -> ChainEnd:
        return cls.aborted(ChainFault.UNATTRIBUTED)

    def resolved(self, *, landed: int, built: int | None) -> ChainEnd:
        if self.outcome is not ChainOutcome.LANDED_PREFIX:
            return self
        if landed == 0 and self.unlanded is not None:
            return self.unlanded
        if landed == built:
            return dataclasses.replace(self, outcome=ChainOutcome.LANDED_WHOLE, stop=None)
        return self


@dataclasses.dataclass
class _OpenRound:
    started: ChainRoundStarted
    built: int | None = None
    truncated_reason: str | None = None
    landed: set[str] = dataclasses.field(default_factory=set)
    observation_id: str | None = None
    vouched_by: str | None = None

    @property
    def owner_task_id(self) -> str:
        return self.started.owner.task_id

    def settled(self, end: ChainEnd) -> ChainRoundSettled:
        landed = sum(1 for m in self.started.members if m.request_id in self.landed)
        end = end.resolved(landed=landed, built=self.built)
        settled = ChainRoundSettled(
            chain_id=self.started.chain_id,
            outcome=end.outcome,
            built=self.built,
            truncated_reason=self.truncated_reason,
            landed=landed,
            stop=end.stop,
            cancel_cause=end.cancel_cause,
            fault=end.fault,
            no_evidence=end.no_evidence,
            observation_id=self.observation_id,
            vouched_by=self.vouched_by if landed else None,
            finals=tuple(ChainFinal(m.request_id, self._final(i, m, end)) for i, m in enumerate(self.started.members)),
        )
        check_settle_covers_round(self.started, settled)
        return settled

    def _final(self, index: int, member: ChainMember, end: ChainEnd) -> MemberFinal:
        if member.request_id in self.landed:
            return MemberFinal.LANDED
        if end.outcome is ChainOutcome.BUILD_DECLINED:
            return MemberFinal.NOT_BUILT
        if index == 0:
            return end.owner_final
        if self.built is None or index >= self.built:
            return MemberFinal.NOT_BUILT
        if member.request_id == end.cancelled_link:
            return MemberFinal.CANCELLED
        return MemberFinal.RESTORED


class ChainRounds:
    """The open rounds, keyed by chain id; each holds member triples, never request objects.

    *retry_verifies* is how many further verifies a round's owner may take
    after its tip, which bounds the round's lifetime deadline.
    """

    def __init__(self, sink: ChainRecordSink, clock: WallClock, *, retry_verifies: int) -> None:
        self._sink = sink
        self._clock = clock
        self._retry_verifies = retry_verifies
        self._open: dict[str, _OpenRound] = {}

    @property
    def open_rounds(self) -> int:
        return len(self._open)

    def mint(self, owner: MergeRequest, plan: ChainPlan, rule_plan: RulePlan | None) -> str | None:
        """Open a round for *owner* chaining *plan*'s links; None when its record could not be written."""
        with self._fail_safe(_STARTED, None, owner.task_id):
            started = self._started(owner, plan, rule_plan)
            self._sink(_STARTED, owner.task_id, started.to_event_data())
            self._open[started.chain_id] = _OpenRound(started)
            return started.chain_id
        return None

    def note_built(self, chain_id: str | None, chain: ChainResult) -> None:
        open_round = self._open.get(chain_id or '')
        if open_round is None:
            return
        with self._fail_safe(_SETTLED, chain_id, open_round.owner_task_id):
            build = ChainBuild.of(None, chain)
            open_round.built, open_round.truncated_reason = build.built, build.truncated_reason

    def note_member_landed(self, chain_id: str | None, request_id: str) -> None:
        open_round = self._open.get(chain_id or '')
        if open_round is not None:
            open_round.landed.add(request_id)

    def note_verdict(self, chain_id: str | None, observation_id: str | None) -> None:
        open_round = self._open.get(chain_id or '')
        if open_round is not None:
            open_round.observation_id = observation_id

    def note_vouched_by(self, chain_id: str | None, verdict: VouchingVerdict | None) -> None:
        """The round is about to land on *verdict*, which is a voucher unless its owner's verify gave it."""
        open_round = self._open.get(chain_id or '')
        if open_round is not None and verdict is not None and verdict.request_id != open_round.started.owner.request_id:
            open_round.vouched_by = verdict.request_id

    def settle(self, chain_id: str | None, end: ChainEnd) -> bool:
        """Close the round with *end*; False when no round *chain_id* is open (the first settle wins)."""
        open_round = self._open.pop(chain_id or '', None)
        if open_round is None:
            return False
        with self._fail_safe(_SETTLED, chain_id, open_round.owner_task_id):
            self._sink(_SETTLED, open_round.owner_task_id, open_round.settled(end).to_event_data())
        return True

    def round_of(self, request_id: str) -> ChainRoundStarted | None:
        """The newest open round *request_id* is the owner or a planned link of.

        A link cut from an older round, or released by its expired hold, can
        join a newer one while the older is open; the newest is its current round.
        """
        return next(
            (
                r.started
                for r in reversed(self._open.values())
                if any(m.request_id == request_id for m in r.started.members)
            ),
            None,
        )

    def chain_id_owned_by(self, request_id: str) -> str | None:
        """The id of the open round *request_id* owns; None when it owns none."""
        return {r.started.owner.request_id: chain_id for chain_id, r in self._open.items()}.get(request_id)

    def settle_open_for_shutdown(self, *, finalizing: frozenset[str]) -> None:
        """Settle every open round as shutdown, except those whose owner request is *finalizing*."""
        for chain_id, open_round in list(self._open.items()):
            if open_round.started.owner.request_id not in finalizing:
                self.settle(chain_id, ChainEnd.torn_down(VerifyCancelCause.SHUTDOWN))

    def _started(self, owner: MergeRequest, plan: ChainPlan, rule_plan: RulePlan | None) -> ChainRoundStarted:
        if rule_plan is None:
            raise ChainRecordError('rule_plan', None, 'a round needs the batch rule plan its members follow')
        kinds = {candidate.request_id: candidate.kind for candidate in rule_plan.members}

        def member(request: MergeRequest) -> ChainMember:
            kind = kinds.get(request.request_id)
            if kind is None:
                raise ChainRecordError('members', request.request_id, 'not a member of the batch rule plan')
            return ChainMember(request.request_id, request.task_id, MemberKind(kind.value))

        members = tuple(member(request) for request in (owner, *plan.links))
        budget = merge_verify_command_budget_secs(owner.config, owner.module_configs)
        tip_deadline = self._clock.now() + owner.config.merge_deep.chain_build_timeout_secs + budget
        return ChainRoundStarted(
            chain_id=f'ch-{uuid.uuid4().hex[:12]}',
            owner=members[0],
            members=members,
            tip_budget_deadline_ts=tip_deadline,
            lifetime_deadline_ts=tip_deadline + self._retry_verifies * budget,
        )

    @contextmanager
    def _fail_safe(self, record_type: EventType, chain_id: str | None, task_id: str | None) -> Iterator[None]:
        try:
            yield
        except Exception as exc:
            self._reject(record_type, chain_id, task_id, exc)

    def _reject(self, record_type: EventType, chain_id: str | None, task_id: str | None, exc: Exception) -> None:
        if isinstance(exc, ChainRecordError):
            field, value = exc.field, exc.value
        else:
            field, value = 'exception', type(exc).__name__
        logger.warning(
            'merge chain round record %s rejected (chain %s, task %s): %s', record_type.value, chain_id, task_id, exc,
            exc_info=not isinstance(exc, ChainRecordError),
        )
        rejected = ChainRecordRejected(record_type.value, chain_id, field, str(value), str(exc))
        try:
            self._sink(EventType.merge_chain_record_rejected, task_id, rejected.to_event_data())
        except Exception:
            logger.warning('merge chain record rejection for chain %s could not be written', chain_id, exc_info=True)
