"""Keeps an auto-eval original and its redo from running together, and closes the half whose partner landed.

``orchestrator/src/orchestrator/harness.py::Harness._maybe_auto_eval`` files the
pair: the redo carries ``metadata.auto_eval_redo`` and ``metadata.auto_eval_pair``
naming the original, and the original carries ``metadata.auto_eval_pair`` naming
the redo.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from pydantic import ValidationError
from shared.task_deferral import parse_utc_timestamp
from shared.task_metadata import DoneProvenance
from shared.task_statuses import TERMINAL, TaskStatus

from orchestrator.merge_lane.git_read import GitReadFailed, git_read
from orchestrator.merge_lane.landing_evidence import Containment, classify_containment

if TYPE_CHECKING:
    from orchestrator.git_ops import GitOps

logger = logging.getLogger(__name__)

_CLOSE_REASON = 'auto-eval-partner-landed'
_IN_FLIGHT: frozenset[str] = frozenset({
    TaskStatus.IN_PROGRESS,
    TaskStatus.REVIEW,
    TaskStatus.MERGE_DEFERRED,
    TaskStatus.INFRA_HOLD,
})


def _metadata_of(row: Mapping[str, Any]) -> Mapping[str, Any] | None:
    metadata = row.get('metadata')
    return metadata if isinstance(metadata, Mapping) else None


def _status_of(row: Mapping[str, Any] | None) -> str | None:
    status = row.get('status') if row is not None else None
    return status if isinstance(status, str) else None


def _utc_or_none(raw: object) -> datetime | None:
    if not isinstance(raw, str):
        return None
    try:
        return parse_utc_timestamp(raw)
    except ValueError:
        return None


@dataclass(frozen=True)
class AutoEvalPair:
    """One half of an auto-eval pair, seen from ``task_id``."""

    task_id: str
    partner_id: str
    is_redo: bool

    @classmethod
    def of(cls, task: Mapping[str, Any]) -> AutoEvalPair | None:
        metadata = _metadata_of(task)
        if metadata is None:
            return None
        raw_partner = metadata.get('auto_eval_pair')
        if raw_partner is None:
            return None
        task_id = str(task.get('id', '')).strip()
        partner_id = str(raw_partner).strip()
        if not partner_id or partner_id == task_id:
            return None
        return cls(task_id=task_id, partner_id=partner_id, is_redo=bool(metadata.get('auto_eval_redo')))

    def partner_blocks(self, partner_status: str | None) -> bool:
        """Whether this half must wait for its partner, whose live status is *partner_status*.

        Either half waits while the other is in flight. The original also waits
        while its redo is pending: the redo is the one meant to run, because the
        original's own branch was set aside when the redo was filed.
        """
        if partner_status in _IN_FLIGHT:
            return True
        return partner_status == TaskStatus.PENDING and not self.is_redo


@dataclass(frozen=True)
class PartnerLanding:
    """The partner's landing on main, read from its ``done_provenance``."""

    partner_id: str
    commit: str
    kind: str

    @classmethod
    def of(cls, partner_id: str, row: Mapping[str, Any] | None) -> PartnerLanding | None:
        if row is None or row.get('status') != TaskStatus.DONE:
            return None
        metadata = _metadata_of(row)
        raw = metadata.get('done_provenance') if metadata is not None else None
        try:
            provenance = DoneProvenance.model_validate(raw)
        except (ValidationError, TypeError):
            return None
        if provenance.kind not in DoneProvenance.COMMIT_REQUIRED_KINDS or not provenance.commit:
            return None
        return cls(partner_id=partner_id, commit=provenance.commit, kind=provenance.kind)

    def note(self, task_id: str) -> str:
        return (
            f'auto-eval pair: partner task {self.partner_id} landed as {self.commit} '
            f'(done_provenance kind={self.kind}); task {task_id}\'s branch adds nothing beyond main'
        )


_ADDS_NOTHING_BY_CONTAINMENT: Mapping[Containment, bool | None] = {
    Containment.CONTAINED: True,
    Containment.NOT_CONTAINED: False,
    Containment.UNKNOWN: None,
}


async def branch_adds_nothing(git_ops: GitOps, branch: str) -> bool | None:
    """Whether *branch* carries nothing main lacks; ``None`` when git cannot say.

    An absent branch carries nothing. Otherwise every commit the branch has
    beyond main must already be on main by patch id.
    """
    tip = await git_ops.resolve_branch_sha(branch)
    if tip is None:
        return True
    main_sha = await git_ops.resolve_branch_sha(git_ops.config.main_branch)
    if main_sha is None:
        return None
    containment = await classify_containment(git_ops, tip=tip, target=main_sha)
    return _ADDS_NOTHING_BY_CONTAINMENT[containment]


async def commit_committed_at(git_ops: GitOps, commit: str) -> datetime | None:
    """*commit*'s committer date as aware UTC; ``None`` when git cannot read it."""
    command = ['git', 'show', '-s', '--format=%cI', '--end-of-options', f'{commit}^{{commit}}']
    try:
        out = await git_read(git_ops, command)
    except GitReadFailed:
        return None
    return _utc_or_none(out.strip())


@dataclass(frozen=True)
class ResumeHold:
    """A resume of ``task_id`` refused because its partner must run alone."""

    task_id: str
    partner_id: str
    partner_status: str

    def note(self) -> str:
        return (
            f'auto-eval pair: resume of task {self.task_id} held because its partner task '
            f'{self.partner_id} is {self.partner_status}; task {self.task_id} stays blocked '
            f'until task {self.partner_id} is no longer {self.partner_status}, and is closed '
            f'found_on_main if task {self.partner_id} lands'
        )


@dataclass(frozen=True)
class _AbstainKey:
    """What a close abstain was decided against; it stands until either changes."""

    landing_commit: str
    main_sha: str


class AutoEvalPairGate:
    """Applies the pair rule at dispatch and at resume, over injected reads and writes.

    ``main_sha`` reads main's tip and ``commit_committed_at`` a commit's
    committer date, each ``None`` when unreadable. ``mark_found_on_main`` takes
    ``(task_id, sha, note, reason)``. ``done_flip_vetoed`` answers whether an
    open escalation on the task vetoes an automatic done-flip
    (docs/task-escalation-state-spec.md E8).

    A half whose partner landed but which may not be closed dispatches
    normally; that abstain is remembered per task until main moves or the
    partner's landing commit changes, so a half waiting for a slot does not
    re-derive it every tick.
    """

    def __init__(
        self,
        *,
        read_task: Callable[[str], Awaitable[Mapping[str, Any] | None]],
        main_sha: Callable[[], Awaitable[str | None]],
        commit_committed_at: Callable[[str], Awaitable[datetime | None]],
        branch_adds_nothing: Callable[[str], Awaitable[bool | None]],
        delivered_checks_block: Callable[[str, Mapping[str, Any] | None], Awaitable[object | None]],
        done_flip_vetoed: Callable[[str], Awaitable[bool]],
        mark_found_on_main: Callable[[str, str, str, str], Awaitable[bool]],
    ) -> None:
        self._read_task = read_task
        self._main_sha = main_sha
        self._commit_committed_at = commit_committed_at
        self._branch_adds_nothing = branch_adds_nothing
        self._delivered_checks_block = delivered_checks_block
        self._done_flip_vetoed = done_flip_vetoed
        self._mark_found_on_main = mark_found_on_main
        self._abstained: dict[str, _AbstainKey] = {}

    async def dispatch_hold(self, task: Mapping[str, Any], status_map: Mapping[str, str]) -> bool:
        """Whether to withhold *task* from dispatch this tick.

        True while its partner holds it, or once the partner has landed and
        this task, whose branch adds nothing beyond main, is closed instead.
        """
        pair = AutoEvalPair.of(task)
        if pair is None:
            return False
        status = status_map.get(pair.partner_id)
        if status is not None and status not in TERMINAL:
            return pair.partner_blocks(status)
        row = await self._read_task(pair.partner_id)
        landing = PartnerLanding.of(pair.partner_id, row)
        if landing is None:
            return pair.partner_blocks(_status_of(row))
        return await self._close_on_partner_landing(pair, task, landing)

    async def resume_hold(self, task: Mapping[str, Any]) -> ResumeHold | None:
        """The hold refusing a resume of *task*, or None when it may re-pend."""
        pair = AutoEvalPair.of(task)
        if pair is None:
            return None
        status = _status_of(await self._read_task(pair.partner_id))
        if status is None or not pair.partner_blocks(status):
            return None
        return ResumeHold(task_id=pair.task_id, partner_id=pair.partner_id, partner_status=status)

    async def _close_on_partner_landing(
        self, pair: AutoEvalPair, task: Mapping[str, Any], landing: PartnerLanding
    ) -> bool:
        main_sha = await self._main_sha()
        key = _AbstainKey(landing.commit, main_sha) if main_sha is not None else None
        if key is not None and self._abstained.get(pair.task_id) == key:
            return False
        if not await self._may_close(pair, task, landing):
            if key is not None:
                self._abstained[pair.task_id] = key
            return False
        self._abstained.pop(pair.task_id, None)
        await self._mark_found_on_main(
            pair.task_id, landing.commit, landing.note(pair.task_id), _CLOSE_REASON,
        )
        return True

    async def _may_close(
        self, pair: AutoEvalPair, task: Mapping[str, Any], landing: PartnerLanding
    ) -> bool:
        if await self._reopened_since(task, landing):
            logger.info(
                'auto-eval pair: task %s not closed on partner %s landing %s: '
                'the task may have been reopened since that commit; dispatching normally',
                pair.task_id, landing.partner_id, landing.commit,
            )
            return False
        block = await self._delivered_checks_block(pair.task_id, _metadata_of(task))
        if block is not None:
            logger.info(
                'auto-eval pair: task %s not closed on partner %s landing %s: '
                'delivered-checks guard refused (%s); dispatching normally',
                pair.task_id, landing.partner_id, landing.commit, block,
            )
            return False
        adds_nothing = await self._branch_adds_nothing(pair.task_id)
        if adds_nothing is not True:
            logger.warning(
                'auto-eval pair: task %s not closed on partner %s landing %s: '
                'branch_adds_nothing=%s; dispatching normally',
                pair.task_id, landing.partner_id, landing.commit, adds_nothing,
            )
            return False
        if await self._done_flip_vetoed(pair.task_id):
            logger.info(
                'auto-eval pair: task %s not closed on partner %s landing %s: '
                'an open escalation vetoes the done-flip; dispatching normally',
                pair.task_id, landing.partner_id, landing.commit,
            )
            return False
        return True

    async def _reopened_since(self, task: Mapping[str, Any], landing: PartnerLanding) -> bool:
        """Whether *task* may have been reopened after *landing*'s commit was made.

        The commit's committer date is the evidence
        fused-memory/src/fused_memory/middleware/done_provenance.py::check_reopen_freshness
        holds a found_on_main stamp to. A reopen not provably older than that
        commit counts, as does an unreadable date on either side.
        """
        metadata = _metadata_of(task)
        raw_reopen_at = metadata.get('reopen_at') if metadata is not None else None
        if raw_reopen_at is None:
            return False
        reopen_at = _utc_or_none(raw_reopen_at)
        if reopen_at is None:
            return True
        committed_at = await self._commit_committed_at(landing.commit)
        return committed_at is None or committed_at <= reopen_at
