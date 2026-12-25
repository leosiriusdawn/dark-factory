"""The known-red book armed from the verify-cache audit, and the audit's view of which reds the book owns.

Contract: plans/rotating-merge-test-schedule-prd.md §6.6 (the audit as an arming source) and open question 8. The
offline lane runs a pass's detect and its confirm in the one worktree reset to the pass head, so a confirmed audit red
whose two run records are both at that head failed twice on one main commit, which is K1's proof.

An audit node maps to its checks in ``_candidate_checks`` alone: ``KnownRedAuditHook`` arms the first one present at
the head, and ``audit_book_owners`` finds the book's fix task through the same candidates.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence

from shared.merge_evidence import Check, CheckKind

from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.known_red import ArmSource, KnownRedBook
from orchestrator.merge_lane.known_red_arm import arm_confirmed
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.offline_lane_confirm import Confirmed, PassOutcome
from orchestrator.offline_lane_episode_state import CommandRecord
from orchestrator.offline_lane_filing import BookOwners, EvidenceNote
from orchestrator.offline_lane_records import Phase, RunRecord
from orchestrator.verify_cache.audit_nodes import NODE_SEPARATOR, PytestNode, parse_node
from orchestrator.verify_cache.audit_run import AUDIT_COMMAND

logger = logging.getLogger(__name__)

#: Which of the named repo-relative files are in a main commit's tree: ``(sha, files) -> present``.
PresentFiles = Callable[[str, Collection[str]], Awaitable[frozenset[str]]]
#: The offline lane's record of one command, read afresh on each call.
LaneRecord = Callable[[str], CommandRecord]

_ONE_COMMIT_PHASES = frozenset({Phase.DETECT, Phase.CONFIRM})


def _candidate_checks(node: PytestNode) -> tuple[FileCheck, ...]:
    """The one home of the audit-node-to-check mapping: its module rooted at its own directory, then at the tree."""
    return tuple(
        FileCheck(Check(CheckKind.TEST, None, node.test), nodeid.split(NODE_SEPARATOR, 1)[0])
        for nodeid in node.repo_nodeids
    )


def _owner_of(text: str, owned: Mapping[tuple[str, str], str]) -> str | None:
    node = parse_node(text)
    candidates = _candidate_checks(node) if isinstance(node, PytestNode) else ()
    return next((owned[(c.file, c.test_id)] for c in candidates if (c.file, c.test_id) in owned), None)


def _owners_among(book: KnownRedBook, nodes: Collection[str]) -> dict[str, str]:
    owned = {(e.check.file, e.check.test_id): e.fix_task_id for e in book.open() if e.fix_task_id}
    found = {text: _owner_of(text, owned) for text in nodes}
    return {text: task_id for text, task_id in found.items() if task_id is not None}


def audit_book_owners(book: KnownRedBook | None) -> BookOwners:
    """For the audit command, each asked node an open entry with a fix task holds, to that task; nothing otherwise."""

    def owners(command: str, nodes: Collection[str]) -> Mapping[str, str]:
        return {} if book is None or command != AUDIT_COMMAND else _owners_among(book, nodes)

    return owners


def _on_one_commit(head: str, run_records: Sequence[RunRecord]) -> bool:
    phases = {record.phase for record in run_records}
    if phases >= _ONE_COMMIT_PHASES and all(record.head == head for record in run_records):
        return True
    found = ', '.join(f'{record.phase} at {record.head}' for record in run_records) or 'no run record'
    logger.warning(
        'known-red audit hook: the audit pass at %s has %s; K1 needs its detect and confirm both on that commit, '
        'so nothing is armed',
        head, found,
    )
    return False


def _pytest_nodes(reproduced: Sequence[str]) -> tuple[PytestNode, ...]:
    parsed = (parse_node(text) for text in reproduced)
    return tuple(dict.fromkeys(node for node in parsed if isinstance(node, PytestNode)))


def _last_green(record: CommandRecord, node: PytestNode) -> str | None:
    episode = record.episodes.get(str(node))
    if episode is not None and episode.live:
        return episode.last_green_head
    return record.last_green_head


class KnownRedAuditHook:
    """The offline lane's pass-outcome hook that arms the book from a confirmed verify-cache-audit red (§6.6)."""

    def __init__(
        self,
        book: KnownRedBook,
        *,
        settings: Callable[[], MergeKnownRedConfig],
        lane_record: LaneRecord,
        present: PresentFiles,
    ) -> None:
        self._book = book
        self._settings = settings
        self._lane_record = lane_record
        self._present = present

    async def __call__(
        self, command: str, head: str, outcome: PassOutcome, run_records: Sequence[RunRecord],
    ) -> tuple[EvidenceNote, ...]:
        if self._settings().mode is not KnownRedMode.ON or command != AUDIT_COMMAND:
            return ()
        if not isinstance(outcome, Confirmed) or not outcome.reproduced or not _on_one_commit(head, run_records):
            return ()
        checks = await self._file_checks(head, _pytest_nodes(outcome.reproduced))
        if not checks:
            return ()
        record = await asyncio.to_thread(self._lane_record, command)
        by_last_green: dict[str | None, list[FileCheck]] = {}
        for node, check in checks.items():
            by_last_green.setdefault(_last_green(record, node), []).append(check)
        for last_green, group in by_last_green.items():
            await arm_confirmed(self._book, group, head, source=ArmSource.AUDIT, last_green_sha=last_green)
        return ()

    async def _file_checks(self, head: str, nodes: Sequence[PytestNode]) -> dict[PytestNode, FileCheck]:
        """Each node whose file is in *head*'s tree, as the check of that file; a node naming none is skipped."""
        candidates = {node: _candidate_checks(node) for node in nodes}
        if not candidates:
            return {}
        present = await self._present(head, {check.file for checks in candidates.values() for check in checks})
        found: dict[PytestNode, FileCheck] = {}
        for node, checks in candidates.items():
            check = next((check for check in checks if check.file in present), None)
            if check is None:
                logger.info('known-red audit hook: %s names no file present at %s; not armed', node, head)
                continue
            found[node] = check
        return found
