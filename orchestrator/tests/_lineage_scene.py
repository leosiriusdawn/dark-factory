"""Builders for lane frontiers the lineage judge reads (task 13293).

Shared by the lineage, lineage-shadow and replay tests. Each builder makes the
lane's own recorded types (``InflightEntry``, ``RealMergeItem``,
``TestedTree``), modelled on test_merge_lane_remerge_base.py's ``_request`` /
``_real_item`` / ``_entry``. Call the builders only from an async test: a
request's result future needs the running loop.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from _merge_lane_fakes import VerifyTask, VerifyTasks
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Evidence, FailingChecks, NoEvidence, ScanBlocker, VerdictFacts

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import MergeResult
from orchestrator.merge_lane.cas_cursor import CasCursor
from orchestrator.merge_lane.pipeline_items import (
    ChainPlan,
    ChainResult,
    InflightEntry,
    InflightStatus,
    LandingCandidate,
    PendingGate,
    RealMergeItem,
)
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember, resolve_tested_tree
from orchestrator.merge_lane.types import GroupMergeRequest, MergeOutcome, MergeRequest

MAIN = 'sha-main'

Lane = Literal['high', 'docs', 'normal']


def red_facts(duration_secs: float = 1.0) -> VerdictFacts:
    """The verdict facts of a red verify."""
    return VerdictFacts(
        evidence=Evidence.RED, no_evidence=None,
        failing=FailingChecks(checks=(), complete=False, blocker=ScanBlocker.NO_CHECKS),
        duration_secs=duration_secs, host='host-a',
    )


def pass_facts(duration_secs: float = 1.0) -> VerdictFacts:
    """The verdict facts of a passing verify."""
    return VerdictFacts(
        evidence=Evidence.PASS, no_evidence=None, failing=None,
        duration_secs=duration_secs, host='host-a',
    )


def no_evidence_facts(kind: NoEvidence, duration_secs: float = 1.0) -> VerdictFacts:
    """The verdict facts of a verify that showed no evidence: a trivial pass, a timeout, an infra fault or a skip."""
    return VerdictFacts(
        evidence=Evidence.NONE, no_evidence=kind, failing=None,
        duration_secs=duration_secs, host='host-a',
    )


Decided = Literal['done', 'blocked', 'conflict', 'superseded']
"""The outcome statuses the lineage tests resolve a request with."""


def resolve(request: MergeRequest, status: Decided) -> None:
    """Resolve *request*'s result future with an outcome of *status*."""
    request.result.set_result(MergeOutcome(status=status))


@dataclass(frozen=True)
class Link:
    """One reserved chain link: its task, its member commit, and optionally its request id."""

    task_id: str
    commit: str
    request_id: str | None = None


class LineageScene:
    """Builds the requests, items and entries of one test's frontier."""

    def __init__(self, config: OrchestratorConfig, verifies: VerifyTasks) -> None:
        self.config = config
        self.verifies = verifies

    def request(
        self, task_id: str, *, lane: Lane = 'normal', request_id: str | None = None,
    ) -> MergeRequest:
        return MergeRequest(
            task_id=task_id,
            branch=QueuedBranch.parse(f'task/{task_id}', self.config.git.branch_prefix),
            worktree=self.config.project_root,
            pre_rebased=False,
            task_files=None,
            module_configs=[],
            config=self.config,
            result=asyncio.get_running_loop().create_future(),
            lane=lane,
            request_id=request_id if request_id is not None else f'mr-{uuid.uuid4().hex[:8]}',
        )

    def train_request(self, task_id: str) -> GroupMergeRequest:
        branch = QueuedBranch.parse(f'task/{task_id}', self.config.git.branch_prefix)

        async def _status_check(_ids: list[str]) -> dict[str, str]:
            return {}

        async def _mark_member_done(_tid: str, _sha: str) -> None:
            return None

        return GroupMergeRequest(
            task_id=task_id,
            branch=branch,
            worktree=self.config.project_root,
            pre_rebased=False,
            task_files=None,
            module_configs=[],
            config=self.config,
            result=asyncio.get_running_loop().create_future(),
            train_id=f'train-{task_id}',
            member_task_ids=[task_id],
            tip_branch=branch,
            tip_task_id=task_id,
            status_check=_status_check,
            mark_member_done=_mark_member_done,
        )

    def item(
        self,
        task_id: str,
        *,
        base: str,
        commit: str | None,
        request: MergeRequest | None = None,
    ) -> RealMergeItem:
        return RealMergeItem(
            request=request if request is not None else self.request(task_id),
            merge_result=MergeResult(success=True, merge_commit=commit),
            merge_wt=Path('/fake/merge-wt'),
            base_sha=base,
            speculative=base != MAIN,
        )

    def entry(
        self,
        task_id: str,
        *,
        base: str,
        commit: str | None,
        verify: VerifyTask | None = None,
        running: bool = True,
        request: MergeRequest | None = None,
        status: InflightStatus | None = None,
        verdict: VerdictFacts | None = None,
        tree: TestedTree | None = None,
        gated: bool = False,
        started_at: float | None = None,
    ) -> InflightEntry:
        """A tree-less, chain-less entry; its verify is pending unless *verify* or ``running=False``."""
        item = self.item(task_id, base=base, commit=commit, request=request)
        task = verify if verify is not None else (self.verifies.pending() if running else None)
        return InflightEntry(
            item=item, lease=None, verify_task=task, merge_wt=item.merge_wt,
            was_speculative=item.speculative, status=status, verdict_facts=verdict,
            tree=tree, gate=self._gate(item) if gated else None, started_at=started_at,
        )

    def chained(
        self,
        task_id: str,
        *,
        base: str,
        commit: str,
        links: Sequence[Link],
        request: MergeRequest | None = None,
        tree: TestedTree | None = None,
        publish_tree: bool = True,
        live_trees: Sequence[TestedTree] = (),
        verdict: VerdictFacts | None = None,
        running: bool = True,
        started_at: float | None = None,
    ) -> InflightEntry:
        """An entry whose dispatch reserved *links* and whose chain built them all.

        Its own members are [own, *links*]; its tree is *tree*, else one
        resolved by tested_tree.resolve_tested_tree over *live_trees*.
        """
        item = self.item(task_id, base=base, commit=commit, request=request)
        link_requests = tuple(
            self.request(link.task_id, request_id=link.request_id) for link in links
        )
        decided: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        decided.set_result(None)
        chain = ChainResult(
            links=[(link.task_id, link.commit) for link in links],
            tip=links[-1].commit,
            link_request_ids=tuple(r.request_id for r in link_requests),
        )
        if tree is None and publish_tree:
            pairs = list(zip(link_requests, links, strict=True))
            tree = self.resolved_tree(base, item.request, commit, live_trees, pairs)
        return InflightEntry(
            item=item, lease=None, verify_task=self.verifies.pending() if running else None,
            merge_wt=item.merge_wt, was_speculative=item.speculative,
            chain=chain, tree=tree, verdict_facts=verdict, started_at=started_at,
            chain_plan=ChainPlan(links=link_requests, base=commit, verify_is_local=True),
            successor_base_decided=decided,
        )

    def own_tree(
        self,
        base: str,
        owner: MergeRequest,
        commit: str,
        links: Sequence[tuple[MergeRequest, Link]] = (),
        *,
        built_on: Sequence[TreeMember] = (),
        root: str | None = None,
    ) -> TestedTree:
        """A tree of *owner*'s own commit then *links*, on *built_on*, rooted at *root* (or *base* on main)."""
        resolved = root if root is not None else (base if base == MAIN else None)
        own = _own_members(owner, commit, links)
        return TestedTree(base_commit=base, root_commit=resolved, members=(*built_on, *own))

    def resolved_tree(
        self,
        base: str,
        owner: MergeRequest,
        commit: str,
        live_trees: Sequence[TestedTree],
        links: Sequence[tuple[MergeRequest, Link]] = (),
    ) -> TestedTree:
        """The tree the lane would record: *base* resolved by commit on main, then over *live_trees*."""
        return resolve_tested_tree(
            base_commit=base, base_on_main=base == MAIN, live_trees=live_trees,
            own_members=_own_members(owner, commit, links),
        )

    def _gate(self, item: RealMergeItem) -> PendingGate:
        commit = item.merge_result.merge_commit or ''
        return PendingGate(
            task=self.verifies.pending_gate(),
            candidate=LandingCandidate(
                item=item, cursor=CasCursor.start(commit, verified_on=item.base_sha),
                merge_wt=item.merge_wt, spec_warm=False,
                warm_results={}, verified_commit=commit,
            ),
            rebased_sha=f'{commit}-rebased',
            rebased_onto='sha-main-2',
        )


def _own_members(
    owner: MergeRequest, commit: str, links: Sequence[tuple[MergeRequest, Link]],
) -> list[TreeMember]:
    own = [TreeMember(owner.request_id, owner.task_id, commit, f'tip-{owner.task_id}', True)]
    return own + [
        TreeMember(request.request_id, request.task_id, link.commit, f'tip-{link.task_id}', True)
        for request, link in links
    ]


def train_entry(scene: LineageScene, task_id: str, *, base: str, commit: str) -> InflightEntry:
    """An entry merging a train (GroupMergeRequest)."""
    return scene.entry(task_id, base=base, commit=commit, request=scene.train_request(task_id))


def docs_entry(scene: LineageScene, task_id: str, *, base: str, commit: str) -> InflightEntry:
    """An entry of a docs-lane request."""
    return scene.entry(task_id, base=base, commit=commit, request=scene.request(task_id, lane='docs'))
