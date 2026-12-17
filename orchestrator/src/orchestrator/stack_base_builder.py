"""Build a base commit from main and several branch tips in the object store,
and record its edges (task 12587; PRD ``plans/start-on-queued-work-prd.md``
section 5.5 step 2).

The base is a chain of two-parent merge commits on top of main, one per tip in
merge order (first-enqueue time, then THE id tie-break): the first parent is
the base so far, the second the tip.  git computes each merge base from real
commits, so a tip whose history already holds an earlier tip merges
correctly.  A tip already contained still gets its commit, so the base is
never main.  Each build stamps its commits with an id of its own, so two
builds of the same tips in the same second never share a base, nor race to
write its edges.  Only objects and the ledger's edge refs are written: the
builder takes no worktree, so it cannot touch one.  A built base can be read
back (:func:`read_base_origin`) for the main it was built on and its build
time, a :class:`BaseOrigin`, or a :class:`BaseOriginUnreadable`.

A base that cannot be built is a :class:`BaseRefusal` whose reason is
structured, so a caller can tell content (tips that do not merge) from a git
fault and from a ledger fault.  A caller's bad input raises ValueError instead.

Layering: this module imports ``orchestrator/src/orchestrator/branch_stack.py``,
``orchestrator/src/orchestrator/ref_ledger.py`` and
``orchestrator/src/orchestrator/id_tie_break.py`` downward, and none of them
imports it.  The git runner is injected, as
``orchestrator/src/orchestrator/branch_stack.py::restack_trial`` receives it.
"""

from __future__ import annotations

import math
import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from orchestrator.branch_stack import (
    BaseEdge,
    BaseEdgesRead,
    StackBaseLedger,
    TreeMergeOutcome,
    merge_in_object_store,
    one_edge_per_task,
    require_full_sha,
)
from orchestrator.id_tie_break import id_tie_break
from orchestrator.ref_ledger import GitRunner

#: The trailer each commit of one build carries, valued with that build's id.
_BUILD_TRAILER = 'Base-build'


@dataclass(frozen=True)
class BaseTip:
    """*edge*'s tip, and when its task was first enqueued to merge (epoch seconds)."""

    edge: BaseEdge
    first_enqueued_at: float

    def __post_init__(self) -> None:
        if not math.isfinite(self.first_enqueued_at):
            raise ValueError(
                f'a base tip needs a finite first-enqueue time, got {self.first_enqueued_at!r}',
            )


@dataclass(frozen=True)
class BuiltBase:
    """The base *commit* built on *main* from *tips*, in merge order: never main
    itself, and one tip per task."""

    commit: str
    main: str
    tips: tuple[BaseTip, ...]

    def __post_init__(self) -> None:
        require_full_sha(self.commit, 'a built base commit')
        require_full_sha(self.main, 'the main a base was built on')
        one_edge_per_task(tip.edge for tip in self.tips)
        if self.commit == self.main:
            raise ValueError(f'a built base cannot be main itself, got {self.commit} for both')

    @property
    def edges(self) -> frozenset[BaseEdge]:
        return frozenset(tip.edge for tip in self.tips)


class BaseRefusalReason(StrEnum):
    #: The tips, or a tip and main, conflict.
    TIPS_DO_NOT_MERGE = 'tips_do_not_merge'
    #: Main or a tip did not resolve, a merge had no answer, or a commit failed.
    GIT_FAILED = 'git_failed'
    #: The edges did not read back as written.
    EDGES_UNRECORDED = 'edges_unrecorded'


@dataclass(frozen=True)
class BaseRefusal:
    """No base was built from *tips*, all of them in merge order.

    ``failed_tip`` is the tip whose merge stopped the build (always set for
    TIPS_DO_NOT_MERGE), and only TIPS_DO_NOT_MERGE names conflicted paths.
    """

    reason: BaseRefusalReason
    tips: tuple[BaseTip, ...]
    failed_tip: BaseTip | None = None
    conflicted_paths: tuple[str, ...] = ()
    detail: str = ''

    def __post_init__(self) -> None:
        if not self.tips:
            raise ValueError(f'a {self.reason} refusal needs the tips it refused, got none')
        content = self.reason is BaseRefusalReason.TIPS_DO_NOT_MERGE
        if content and self.failed_tip is None:
            raise ValueError(f'a {self.reason} refusal needs the tip that failed')
        if self.failed_tip is not None and self.failed_tip not in self.tips:
            raise ValueError(
                f'the failed tip of task {self.failed_tip.edge.task!r} is not one of the refused tips',
            )
        if self.conflicted_paths and not content:
            raise ValueError(
                f'a {self.reason} refusal cannot name conflicted paths {self.conflicted_paths}',
            )


@dataclass(frozen=True)
class _Refusals:
    """Builds every refusal of one build, each carrying all *tips* in merge order."""

    tips: tuple[BaseTip, ...]

    def refuse(
        self, reason: BaseRefusalReason, *, failed_tip: BaseTip | None = None,
        conflicted_paths: tuple[str, ...] = (), detail: str = '',
    ) -> BaseRefusal:
        return BaseRefusal(reason, self.tips, failed_tip, conflicted_paths, detail)


def _merge_order(tips: Iterable[BaseTip]) -> tuple[BaseTip, ...]:
    return tuple(
        sorted(tips, key=lambda tip: (tip.first_enqueued_at, id_tie_break(tip.edge.task))),
    )


async def build_base(
    run: GitRunner, repo_root: Path, *, main: str, tips: Sequence[BaseTip],
) -> BuiltBase | BaseRefusal:
    """Merge *tips* onto *main* in merge order, in the object store, and record
    the base's edges.  Refuses rather than raises on anything git or the
    ledger answers; raises ValueError for no tips or two tips of one task."""
    edges = one_edge_per_task(tip.edge for tip in tips)
    ordered = _merge_order(tips)
    refusals = _Refusals(ordered)
    rc, out, err = await run(['git', 'rev-parse', '--verify', f'{main}^{{commit}}'], cwd=repo_root)
    if rc != 0:
        return refusals.refuse(
            BaseRefusalReason.GIT_FAILED,
            detail=f'main {main!r} does not resolve: {err.strip() or f"exit {rc}"}',
        )
    main_sha = base = out.strip()
    build_id = uuid.uuid4().hex
    for tip in ordered:
        merged = await _merge_tip(run, repo_root, base, tip, refusals, build_id=build_id)
        if isinstance(merged, BaseRefusal):
            return merged
        base = merged
    read = await StackBaseLedger(repo_root, run).record_edges(base, edges)
    if not read.names(edges):
        return refusals.refuse(
            BaseRefusalReason.EDGES_UNRECORDED, detail=_read_back_detail(base, read),
        )
    return BuiltBase(base, main_sha, ordered)


async def _merge_tip(
    run: GitRunner, repo_root: Path, base: str, tip: BaseTip, refusals: _Refusals, *,
    build_id: str,
) -> str | BaseRefusal:
    """The merge commit of *tip* onto *base*, stamped with *build_id*, or the
    refusal that stops the build."""
    edge = tip.edge
    merged = await merge_in_object_store(run, repo_root, ours=base, theirs=edge.tip)
    if merged.outcome is TreeMergeOutcome.CONFLICT:
        return refusals.refuse(
            BaseRefusalReason.TIPS_DO_NOT_MERGE, failed_tip=tip,
            conflicted_paths=merged.conflicted_paths,
            detail=f'task {edge.task} at {edge.tip[:12]} conflicts with main and the tips before it',
        )
    if merged.outcome is TreeMergeOutcome.UNKNOWN or merged.tree is None:
        return refusals.refuse(
            BaseRefusalReason.GIT_FAILED, failed_tip=tip,
            detail=f'merging task {edge.task} at {edge.tip[:12]}: {merged.detail}',
        )
    message = f'Early-start base: merge task {edge.task} ({edge.kind}) at {edge.tip[:12]}'
    rc, out, err = await run(
        [
            'git', 'commit-tree', merged.tree, '-p', base, '-p', edge.tip,
            '-m', message, '-m', f'{_BUILD_TRAILER}: {build_id}',
        ],
        cwd=repo_root,
    )
    if rc != 0:
        return refusals.refuse(
            BaseRefusalReason.GIT_FAILED, failed_tip=tip,
            detail=f'committing the merge of task {edge.task}: {err.strip() or f"exit {rc}"}',
        )
    return out.strip()


@dataclass(frozen=True)
class BaseOrigin:
    """The *main* a built base was built on, and when it was built (its base
    commit's committer time, epoch seconds)."""

    main: str
    built_at: float

    def __post_init__(self) -> None:
        require_full_sha(self.main, 'the main a base was built on')
        if not math.isfinite(self.built_at):
            raise ValueError(f'a base origin needs a finite build time, got {self.built_at!r}')


@dataclass(frozen=True)
class BaseOriginUnreadable:
    """*base* could not be read back as a built base; *detail* says why."""

    base: str
    detail: str


async def read_base_origin(
    run: GitRunner, repo_root: Path, base: str, *, merges: int,
) -> BaseOrigin | BaseOriginUnreadable:
    """The main *base* was built on and its build time, read from the base
    commit's first-parent chain: *merges* commits stamped with one build id,
    then main, which is not.  Second parents are never read: ``commit-tree``
    drops a duplicate parent, so a tip that is main leaves none.  Anything
    else answers unreadable; raises ValueError for *merges* below one."""
    if merges < 1:
        raise ValueError(f'a built base has at least one merge, got {merges}')
    rc, out, err = await run(
        [
            'git', 'log', '--first-parent', '-n', str(merges + 1),
            # NUL before each field: a runner may strip its output, and str.strip
            # takes the ASCII unit and record separators for whitespace, not NUL.
            f'--format=%x00%H%x00%ct%x00%(trailers:key={_BUILD_TRAILER},valueonly,separator=%x2C)',
            base, '--',
        ],
        cwd=repo_root,
    )
    if rc != 0:
        return BaseOriginUnreadable(base, f'git log failed: {err.strip() or f"exit {rc}"}')
    fields = [field.strip() for field in out.split('\x00')[1:]]
    records = [tuple(fields[at:at + 3]) for at in range(0, len(fields), 3)]
    if len(records) != merges + 1 or any(len(record) != 3 for record in records):
        return BaseOriginUnreadable(
            base,
            f'its first-parent chain has {len(records)} commits; '
            f'{merges} merges on main need {merges + 1}',
        )
    build_id = records[0][2]
    if not build_id:
        return BaseOriginUnreadable(base, f'it carries no {_BUILD_TRAILER} trailer')
    stray = next((record[0] for record in records[1:merges] if record[2] != build_id), None)
    if stray is not None:
        return BaseOriginUnreadable(base, f'{stray} below it is not of its build {build_id}')
    main, _, main_build = records[merges]
    if main_build == build_id:
        return BaseOriginUnreadable(base, f'more than {merges} commits carry its build {build_id}')
    try:
        return BaseOrigin(main=main, built_at=float(records[0][1]))
    except ValueError as exc:
        return BaseOriginUnreadable(base, str(exc))


def _read_back_detail(base: str, read: BaseEdgesRead) -> str:
    found = read.detail or ', '.join(
        sorted(f'{edge.kind} {edge.task} at {edge.tip[:12]}' for edge in read.edges),
    )
    return f'the edges of {base} read back {read.state}: {found or "no edges"}'
