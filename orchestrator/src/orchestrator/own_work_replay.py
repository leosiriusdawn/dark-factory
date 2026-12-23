"""The settle's move of a stacked branch's own work onto main
(plans/start-on-queued-work-prd.md §5.6 step 3): by replay, or, for a branch
that merged main above its base, by carrying its resolved tree.

A branch's own commits are those above its recorded stack base
(``orchestrator/src/orchestrator/branch_stack.py::StackBaseLedger``).  The
replay moves them onto main and PAUSES at a conflict instead of aborting; the
record is dropped only once the replay is complete.  Each call is stateless: a
paused result carries everything its continue or abort needs.

A branch that merged main above its base carries main's commits, and its
resolutions of them, above the base; a replay would linearise main's commits
and lose those resolutions (task 14699).  :func:`read_carry_evidence` reads,
without moving anything, whether such a branch may instead be carried onto the
main it merged as one commit of its own tree: every merge base, borrowed tip
and off-main commit must be accounted for, or the answer is REJECTED naming
the first that is not; UNDETERMINED when whether it merged main cannot be read.
A borrowed tip is accounted for by ancestry, or, for an edge whose task landed
rebased (task 14988), by its task's recorded landing on that main plus a
patch-equivalent on it of every commit the tip holds off it.  :func:`carry_resolved_tree_onto_main` then makes that
one commit, preserves the original tip under :data:`CARRIED_TIP_REF_NAMESPACE`,
moves the branch and drops the record each by compare-and-swap, and rolls the
branch back when a read-back fails.  A carry interrupted after its branch moved
reads back as CARRIED, and carrying that only drops the record.

A replay that pauses records no rebase drops:
``orchestrator/src/orchestrator/rebase_drops.py::run_rebase_reporting_drops``
measures a rebase only when it exits 0 at once, so an own commit the replay
skips because main already carries it leaves no ``RebaseDropLedger`` record
once the replay has paused.

Layering as branch_stack: the git runner is injected, and nothing here imports
git_ops or merge_lane.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from orchestrator.branch_stack import (
    BaseEdge,
    StackBaseLedger,
    StackBaseRead,
    StackRecordState,
    conflicted_paths,
    read_cherry,
)
from orchestrator.rebase_drops import run_rebase_reporting_drops
from orchestrator.rebase_recovery import (
    RECOVERY_GIT,
    abort_recovery_hint,
    guarded_abort,
    operation_still_in_progress,
)
from orchestrator.ref_ledger import GitReadError, GitRunner, git_out, prune_orphaned_records
from orchestrator.stack_base_builder import BaseOriginUnreadable, read_base_origin


class ReplayOutcome(StrEnum):
    NOT_STACKED = 'not_stacked'
    COMPLETED = 'completed'
    PAUSED = 'paused'
    REFUSED = 'refused'
    CHECK_FAILED = 'check_failed'
    ABORTED = 'aborted'
    ABORT_FAILED = 'abort_failed'


_MAY_STOP_BEFORE_THE_RANGE_IS_KNOWN = frozenset({ReplayOutcome.NOT_STACKED, ReplayOutcome.REFUSED})


@dataclass(frozen=True)
class OwnWorkReplay:
    """Verdict of replaying *branch*'s commits above *base* onto *onto*, in
    *worktree*, from the tip *old_tip*.  Only NOT_STACKED and REFUSED may stop
    before that range is known; COMPLETED, and only it, carries ``new_tip``.

    A CHECK_FAILED with the branch checked out and nothing in progress has
    put the branch back on *old_tip*, and a record naming no base back on
    *base*; its detail says whether that held.
    """

    outcome: ReplayOutcome
    branch: str
    worktree: Path
    onto: str | None
    base: str | None
    old_tip: str | None
    new_tip: str | None = None
    conflicted_paths: tuple[str, ...] = ()
    detail: str = ''

    def __post_init__(self) -> None:
        if (self.outcome is ReplayOutcome.COMPLETED) != (self.new_tip is not None):
            raise ValueError(
                f'a {self.outcome} replay of {self.branch} cannot have new tip {self.new_tip}',
            )
        range_unknown = None in (self.onto, self.base, self.old_tip)
        if range_unknown and self.outcome not in _MAY_STOP_BEFORE_THE_RANGE_IS_KNOWN:
            raise ValueError(
                f'a {self.outcome} replay of {self.branch} needs onto, base and old tip',
            )


class _Unmet(Exception):
    """A condition the replay checks does not hold; the message names it."""


@dataclass(frozen=True)
class _Range:
    """What one replay moves: *branch*'s commits above *base*, from *old_tip*, onto *onto*."""

    branch: str
    worktree: Path
    onto: str
    base: str
    old_tip: str

    def result(
        self, outcome: ReplayOutcome, *, new_tip: str | None = None,
        conflicted: tuple[str, ...] = (), detail: str = '',
    ) -> OwnWorkReplay:
        return OwnWorkReplay(
            outcome=outcome, branch=self.branch, worktree=self.worktree, onto=self.onto,
            base=self.base, old_tip=self.old_tip, new_tip=new_tip,
            conflicted_paths=conflicted, detail=detail,
        )


async def replay_own_work_onto_main(
    run: GitRunner, worktree: Path, *, ledger: StackBaseLedger, branch: str, main_ref: str,
) -> OwnWorkReplay:
    """Replay *branch*'s commits above its recorded base onto *main_ref*, in *worktree*."""
    record = await ledger.read(branch)
    if record.state is StackRecordState.ABSENT:
        return _not_started(ReplayOutcome.NOT_STACKED, branch, worktree)
    try:
        replay = await _range_to_replay(run, worktree, branch=branch, main_ref=main_ref, record=record)
    except (GitReadError, _Unmet) as exc:
        return _not_started(ReplayOutcome.REFUSED, branch, worktree, base=record.base, detail=str(exc))
    rebased = await run_rebase_reporting_drops(
        run, worktree, onto=replay.onto, upstream=replay.base,
    )
    if rebased.ok:
        return await _finish(run, ledger, replay)
    return await _stopped(run, replay, rebased.stderr)


def _not_started(
    outcome: ReplayOutcome, branch: str, worktree: Path, *, base: str | None = None,
    detail: str = '',
) -> OwnWorkReplay:
    return OwnWorkReplay(
        outcome=outcome, branch=branch, worktree=worktree, onto=None, base=base, old_tip=None,
        detail=detail,
    )


async def _range_to_replay(
    run: GitRunner, worktree: Path, *, branch: str, main_ref: str, record: StackBaseRead,
) -> _Range:
    """The range a replay may start on; raises naming the first refusal."""
    if record.base is None:
        raise _Unmet(f'the stack-base record of {branch} is unreadable: {record.detail}')
    if await asyncio.to_thread(operation_still_in_progress, worktree):
        raise _Unmet(f'a git operation is already in progress in {worktree}')
    old_tip = await _head(run, worktree)
    await _require_head_on(run, worktree, branch)
    onto = (await git_out(run, worktree, 'rev-parse', '--verify', f'{main_ref}^{{commit}}')).strip()
    if not await _is_ancestor(run, worktree, record.base, old_tip):
        raise _Unmet(f'the recorded base {record.base} is not below {branch} at {old_tip}')
    return _Range(branch=branch, worktree=worktree, onto=onto, base=record.base, old_tip=old_tip)


#: GIT_EDITOR outranks ``core.editor``, so only the environment keeps an
#: editor the orchestrator inherited from opening on the replayed message.
_CONTINUE_KEEPING_THE_MESSAGE = ('env', 'GIT_EDITOR=true', *RECOVERY_GIT, 'rebase', '--continue')


async def continue_own_work_replay(
    run: GitRunner, paused: OwnWorkReplay, *, ledger: StackBaseLedger,
) -> OwnWorkReplay:
    """Continue a PAUSED replay once its conflict is resolved and staged.  A
    rebase that already ended outside this call is checked as a finished one."""
    replay = _paused_range(paused, 'continue')
    rc, _, err = await run(list(_CONTINUE_KEEPING_THE_MESSAGE), cwd=replay.worktree)
    if rc != 0 and await asyncio.to_thread(operation_still_in_progress, replay.worktree):
        return await _paused(run, replay, err)
    return await _finish(run, ledger, replay)


async def abort_own_work_replay(run: GitRunner, paused: OwnWorkReplay) -> OwnWorkReplay:
    """Abort a PAUSED replay.  The record is written only at completion, so it
    is left as it was; ABORTED means the branch is back on its old tip."""
    replay = _paused_range(paused, 'abort')
    aborted = await guarded_abort('rebase', replay.worktree, run)
    problem = await _left_after_abort(run, replay, wedged=aborted.wedged)
    if problem is None:
        return replay.result(ReplayOutcome.ABORTED)
    return replay.result(
        ReplayOutcome.ABORT_FAILED,
        detail=(
            f'{problem} (git rebase --abort exited {aborted.rc}: '
            f'{aborted.stderr.strip() or "no output"}). '
            f'{abort_recovery_hint(replay.worktree)}'
        ),
    )


def _paused_range(replay: OwnWorkReplay, verb: str) -> _Range:
    onto, base, old_tip = replay.onto, replay.base, replay.old_tip
    if replay.outcome is not ReplayOutcome.PAUSED or onto is None or base is None or old_tip is None:
        raise ValueError(f'only a paused replay can {verb}; {replay.branch} is {replay.outcome}')
    return _Range(
        branch=replay.branch, worktree=replay.worktree, onto=onto, base=base, old_tip=old_tip,
    )


async def _left_after_abort(run: GitRunner, replay: _Range, *, wedged: bool) -> str | None:
    """What is wrong after an abort, or None when it did not wedge and HEAD is
    back on the old tip."""
    if wedged:
        return f'the rebase is still in progress in {replay.worktree}, or it could not be inspected'
    try:
        head = await _head(run, replay.worktree)
    except GitReadError as exc:
        return f'HEAD of {replay.worktree} is unreadable after the abort: {exc}'
    if head != replay.old_tip:
        return f'after the abort HEAD is {head}, not the old tip {replay.old_tip}'
    return None


async def _stopped(run: GitRunner, replay: _Range, stderr: str) -> OwnWorkReplay:
    """A replay git did not finish: PAUSED while its rebase is in progress, never aborted."""
    if not await asyncio.to_thread(operation_still_in_progress, replay.worktree):
        return replay.result(ReplayOutcome.REFUSED, detail=f'git refused the replay: {stderr.strip()}')
    return await _paused(run, replay, stderr)


async def _paused(run: GitRunner, replay: _Range, stderr: str) -> OwnWorkReplay:
    return replay.result(
        ReplayOutcome.PAUSED, conflicted=await conflicted_paths(run, replay.worktree),
        detail=stderr.strip(),
    )


async def _finish(run: GitRunner, ledger: StackBaseLedger, replay: _Range) -> OwnWorkReplay:
    """COMPLETED once the replay is checked complete and its record dropped;
    otherwise CHECK_FAILED naming the first check that failed.  A check failing
    once the branch is known checked out with nothing in progress aborts the
    replay (PRD §5.6 step 3): see :func:`_roll_back`."""
    try:
        await _require_settled_on_branch(run, replay)
    except (GitReadError, _Unmet) as exc:
        return replay.result(ReplayOutcome.CHECK_FAILED, detail=str(exc))
    try:
        new_tip = await _tip_starting_at_main(run, replay)
        await _drop_record(ledger, replay)
    except (GitReadError, _Unmet) as exc:
        rolled_back = await _roll_back(run, ledger, replay)
        return replay.result(ReplayOutcome.CHECK_FAILED, detail=f'{exc}; {rolled_back}')
    return replay.result(ReplayOutcome.COMPLETED, new_tip=new_tip)


async def _require_settled_on_branch(run: GitRunner, replay: _Range) -> None:
    if await asyncio.to_thread(operation_still_in_progress, replay.worktree):
        raise _Unmet(f'a git operation is still in progress in {replay.worktree}')
    await _require_head_on(run, replay.worktree, replay.branch)


async def _tip_starting_at_main(run: GitRunner, replay: _Range) -> str:
    new_tip = await _head(run, replay.worktree)
    if not await _is_ancestor(run, replay.worktree, replay.onto, new_tip):
        raise _Unmet(f'{replay.branch} at {new_tip} does not start at main {replay.onto}')
    return new_tip


async def _drop_record(ledger: StackBaseLedger, replay: _Range) -> None:
    ref = ledger.ref_for(replay.branch)
    before = await ledger.read(replay.branch)
    if not before.names(replay.base):
        raise _Unmet(
            f'the stack-base record {ref} reads {before.state} {before.base}, '
            f'not the base {replay.base} the replay started from',
        )
    await ledger.forget(replay.branch, expected=replay.base)
    after = await ledger.read(replay.branch)
    if after.state is not StackRecordState.ABSENT:
        raise _Unmet(
            f'the stack-base record {ref} still reads {after.state} {after.base} after the drop',
        )


async def _roll_back(run: GitRunner, ledger: StackBaseLedger, replay: _Range) -> str:
    """Put the branch back on its old tip, and a record naming no base back on
    the replay's base; a record naming another base is another writer's and is
    left alone.  Returns the clause saying whether that held."""
    _, head_out, _ = await run(['git', 'rev-parse', '--verify', 'HEAD'], cwd=replay.worktree)
    left_at = head_out.strip() or 'an unread HEAD'
    rc, _, err = await run(['git', 'reset', '--hard', replay.old_tip], cwd=replay.worktree)
    record = await ledger.read(replay.branch)
    if record.state is not StackRecordState.RECORDED:
        record = await ledger.ensure_record(replay.branch, replay.base)
    branch_clause = (
        f'the branch is back on its old tip {replay.old_tip} from {left_at}' if rc == 0
        else f'rolling the branch back to {replay.old_tip} FAILED: {err.strip()}'
    )
    return f'{branch_clause}; the record reads {record.state} {record.base}'


async def _head(run: GitRunner, worktree: Path) -> str:
    return (await git_out(run, worktree, 'rev-parse', '--verify', 'HEAD')).strip()


async def _require_head_on(run: GitRunner, worktree: Path, branch: str) -> None:
    rc, out, err = await run(['git', 'symbolic-ref', '--quiet', 'HEAD'], cwd=worktree)
    if rc != 0 or out.strip() != f'refs/heads/{branch}':
        found = out.strip() or err.strip() or 'a detached HEAD'
        raise _Unmet(f'HEAD of {worktree} is {found}, not {branch}')


async def _is_ancestor(run: GitRunner, worktree: Path, ancestor: str, descendant: str) -> bool:
    command = ('git', 'merge-base', '--is-ancestor', ancestor, descendant)
    rc, _, err = await run(list(command), cwd=worktree)
    if rc not in (0, 1):
        raise GitReadError(command, err)
    return rc == 0


class CarryEvidenceKind(StrEnum):
    #: Every merge base of main and the tip is below the base: the ordinary replay applies.
    NO_MAIN_MERGE = 'no_main_merge'
    #: The branch merged main, and everything it carries off main is accounted for.
    CARRIABLE = 'carriable'
    #: The branch was already carried and only its record is left to drop.
    CARRIED = 'carried'
    #: The branch merged main above its base, or was already carried, and a
    #: carry condition fails; the detail names it.
    REJECTED = 'rejected'
    #: Whether the branch merged main above its base could not be read: no
    #: readable record, a recorded base that is not below the tip and is no
    #: carried tip, or a failed git read; the detail says why.
    UNDETERMINED = 'undetermined'


@dataclass(frozen=True)
class CarryEvidence:
    """What git says of carrying *branch*'s resolved tree onto *main*, the
    merge base it already holds.  CARRIABLE names base, old tip and main;
    CARRIED names base, old tip and the preserved tip it was carried from;
    REJECTED, which means a merge of main was found, names base, old tip and
    the failed condition; UNDETERMINED names why the merge could not be read."""

    kind: CarryEvidenceKind
    branch: str
    worktree: Path
    base: str | None = None
    old_tip: str | None = None
    main: str | None = None
    carried_from: str | None = None
    detail: str = ''

    def __post_init__(self) -> None:
        needs: dict[CarryEvidenceKind, tuple[str, ...]] = {
            CarryEvidenceKind.CARRIABLE: ('base', 'old_tip', 'main'),
            CarryEvidenceKind.CARRIED: ('base', 'old_tip', 'carried_from'),
            CarryEvidenceKind.REJECTED: ('base', 'old_tip', 'detail'),
            CarryEvidenceKind.UNDETERMINED: ('detail',),
        }
        missing = [name for name in needs.get(self.kind, ()) if not getattr(self, name)]
        if missing:
            raise ValueError(
                f'{self.kind} carry evidence for {self.branch} needs {", ".join(missing)}',
            )


async def read_carry_evidence(
    run: GitRunner, worktree: Path, *, ledger: StackBaseLedger, branch: str, main_ref: str,
    edge_landings: Mapping[str, str],
) -> CarryEvidence:
    """Whether *branch*, checked out in *worktree*, merged main above its
    recorded base and, if so, whether its resolved tree may be carried onto
    the main it merged.  Read-only: never moves a ref.  Detection reads the
    record, the branch and main only, so a branch that never merged main
    answers NO_MAIN_MERGE whatever its worktree, and the replay refuses it
    with its own reason; a detection that cannot read answers UNDETERMINED.
    Only a branch found to have merged main, or already carried, is checked
    against the carry conditions, and a failed one answers REJECTED.

    *edge_landings* is the commit each edge task's recorded landing names, by
    task id, read by the caller.  An edge whose tip is on the merged main needs
    no entry; an edge whose task landed rebased is refused without one."""
    record = await ledger.read(branch)
    if record.base is None:
        return CarryEvidence(
            CarryEvidenceKind.UNDETERMINED, branch, worktree,
            detail=(
                f'the stack-base record of {branch} reads {record.state}'
                f'{": " + record.detail if record.detail else ""}'
            ),
        )
    base = record.base
    try:
        found = await _detect_main_merge(run, worktree, ledger, branch, main_ref, base)
    except (GitReadError, _Unmet) as exc:
        return CarryEvidence(
            CarryEvidenceKind.UNDETERMINED, branch, worktree, base=base, detail=str(exc),
        )
    if isinstance(found, CarryEvidence):
        return found
    try:
        return await _carry_conditions(
            run, worktree, ledger, branch, base, found, edge_landings=edge_landings,
        )
    except (GitReadError, _Unmet) as exc:
        return CarryEvidence(
            CarryEvidenceKind.REJECTED, branch, worktree, base=base, old_tip=found.tip,
            detail=str(exc),
        )


@dataclass(frozen=True)
class _MainMerge:
    """A branch found to have merged main above its base (*merge_bases*), or
    already carried (*carried*)."""

    tip: str
    main: str
    merge_bases: tuple[str, ...] = ()
    carried: CarryEvidence | None = None


async def _detect_main_merge(
    run: GitRunner, worktree: Path, ledger: StackBaseLedger, branch: str, main_ref: str,
    base: str,
) -> CarryEvidence | _MainMerge:
    """NO_MAIN_MERGE evidence, or the merge of main found.  Reads the branch
    ref, not HEAD, so neither a detached HEAD nor an operation in progress
    changes the answer; raises when the merge cannot be read."""
    tip = (await git_out(run, worktree, 'rev-parse', '--verify', f'refs/heads/{branch}^{{commit}}')).strip()
    main = (await git_out(run, worktree, 'rev-parse', '--verify', f'{main_ref}^{{commit}}')).strip()
    if not await _is_ancestor(run, worktree, base, tip):
        carried = await _carried_evidence(run, worktree, ledger, branch, base=base, tip=tip, main=main)
        return _MainMerge(tip, main, carried=carried)
    merge_bases = tuple((await git_out(run, worktree, 'merge-base', '--all', main, tip)).split())
    below_base = [await _is_ancestor(run, worktree, sha, base) for sha in merge_bases]
    if all(below_base):
        return CarryEvidence(
            CarryEvidenceKind.NO_MAIN_MERGE, branch, worktree, base=base, old_tip=tip, main=main,
        )
    return _MainMerge(tip, main, merge_bases=merge_bases)


async def _carry_conditions(
    run: GitRunner, worktree: Path, ledger: StackBaseLedger, branch: str, base: str,
    found: _MainMerge, *, edge_landings: Mapping[str, str],
) -> CarryEvidence:
    """CARRIED or CARRIABLE for a branch that merged main; raises naming the
    first carry condition that fails."""
    await _require_clean_on_branch(run, worktree, branch)
    head = await _head(run, worktree)
    if head != found.tip:
        raise _Unmet(f'HEAD of {worktree} is {head}, not {branch} at {found.tip}: the branch moved')
    if found.carried is not None:
        return found.carried
    if len(found.merge_bases) != 1:
        raise _Unmet(
            f'{branch} at {found.tip} and main {found.main} have {len(found.merge_bases)} merge '
            f'bases ({", ".join(found.merge_bases)}); a carry needs exactly one',
        )
    [merged] = found.merge_bases
    await _require_borrowed_tips_on(run, ledger, base, merged, edge_landings)
    await _require_own_line(run, worktree, branch, tip=found.tip, base=base, merged=merged)
    return CarryEvidence(
        CarryEvidenceKind.CARRIABLE, branch, worktree, base=base, old_tip=found.tip, main=merged,
    )


async def _require_clean_on_branch(run: GitRunner, worktree: Path, branch: str) -> None:
    """No git operation in progress, HEAD on *branch*, and no tracked change
    uncommitted.  Untracked files are not read: ``.claude`` stays untracked by design."""
    if await asyncio.to_thread(operation_still_in_progress, worktree):
        raise _Unmet(f'a git operation is in progress in {worktree}')
    await _require_head_on(run, worktree, branch)
    for check in (('diff-index', '--quiet', '--cached', 'HEAD', '--'), ('diff-files', '--quiet')):
        rc, _, err = await run(['git', *check], cwd=worktree)
        if rc == 1:
            raise _Unmet(f'tracked changes in {worktree} are not committed (git {check[0]})')
        if rc != 0:
            raise GitReadError(('git', *check), err)


async def _require_borrowed_tips_on(
    run: GitRunner, ledger: StackBaseLedger, base: str, merged: str,
    edge_landings: Mapping[str, str],
) -> None:
    """The base's origin main is on *merged*; every recorded edge tip is on it,
    or its task landed rebased onto it (:func:`_require_landed_rebased`); and,
    apart from such rebased tips' commits, only the base's build commits are not."""
    root = ledger.repo_root
    edges = await ledger.edges_of(base)
    if not edges.edges:
        raise _Unmet(f'the edges of the base {base} read {edges.state}: {edges.detail or "none"}')
    origin = await read_base_origin(run, root, base, merges=len(edges.edges))
    if isinstance(origin, BaseOriginUnreadable):
        raise _Unmet(f'the base {base} does not read back as a built base: {origin.detail}')
    if not await _is_ancestor(run, root, origin.main, merged):
        raise _Unmet(
            f'the main the base was built on, {origin.main}, is not on the main {merged} '
            'the branch merged',
        )
    accounted: set[str] = set()
    for edge in sorted(edges.edges, key=lambda edge: edge.task):
        if await _is_ancestor(run, root, edge.tip, merged):
            continue
        await _require_landed_rebased(run, root, edge, merged, edge_landings)
        accounted.update((await git_out(run, root, 'rev-list', edge.tip, f'^{merged}')).split())
    off_main = (await git_out(run, root, 'rev-list', base, f'^{merged}')).split()
    synthetic = [sha for sha in off_main if sha not in accounted]
    if len(synthetic) != len(edges.edges):
        raise _Unmet(
            f'{len(synthetic)} commits of the base {base} are not on the main {merged} the branch '
            f'merged; only its {len(edges.edges)} build commits may be',
        )


async def _require_landed_rebased(
    run: GitRunner, root: Path, edge: BaseEdge, merged: str, edge_landings: Mapping[str, str],
) -> None:
    """*edge*'s tip, not on *merged*, is accounted for as its task's rebased
    landing: the task's recorded landing commit is on *merged*, and git cherry
    lists at least one commit of the tip off *merged* and every one of them as
    patch-equivalent to a commit on it.  Merges are not listed, so an empty
    list proves nothing landed."""
    unmet = f'the tip of task {edge.task}, {edge.tip}, is not on the main {merged} the branch merged'
    landing = edge_landings.get(edge.task)
    if landing is None:
        raise _Unmet(f'{unmet}, and no landing of task {edge.task} is recorded')
    if not await _is_ancestor(run, root, landing, merged):
        raise _Unmet(f'{unmet}, and its recorded landing {landing} is not on that main either')
    cherry = await read_cherry(run, root, upstream=merged, head=edge.tip)
    if cherry.missing:
        raise _Unmet(
            f'{unmet}, and its commits {", ".join(cherry.missing)} have no patch-equivalent on it',
        )
    if not cherry.equivalent:
        raise _Unmet(
            f'{unmet}, and none of its commits beyond that main has a patch-equivalent on it: '
            'only merges are off it',
        )


async def _require_own_line(
    run: GitRunner, worktree: Path, branch: str, *, tip: str, base: str, merged: str,
) -> None:
    """Every commit of *tip* on neither *merged* nor *base* lies on the
    first-parent line from *tip* down to *base*."""
    line = (await git_out(run, worktree, 'rev-list', '--first-parent', tip, f'^{base}')).split()
    if not line:
        raise _Unmet(f'{branch} at {tip} has no commit above its base {base}')
    bottom_parent = (await git_out(run, worktree, 'rev-parse', '--verify', f'{line[-1]}^1')).strip()
    if bottom_parent != base:
        raise _Unmet(
            f'the first-parent line of {branch} from {tip} does not end on its base {base}',
        )
    own = set(line)
    off_main = (await git_out(run, worktree, 'rev-list', tip, f'^{merged}', f'^{base}')).split()
    stray = next((sha for sha in off_main if sha not in own), None)
    if stray is not None:
        raise _Unmet(
            f'commit {stray} on {branch} is on neither the main {merged} it merged, its base '
            f'{base}, nor its own first-parent line',
        )


async def _carried_evidence(
    run: GitRunner, worktree: Path, ledger: StackBaseLedger, branch: str, *, base: str,
    tip: str, main: str,
) -> CarryEvidence:
    """CARRIED, on positive evidence only, for a branch whose recorded base is
    not below its tip; otherwise raises naming the condition that failed."""
    refused = f'the recorded base {base} is not below {branch} at {tip}, and it is not a carried tip'
    trailer = (await git_out(
        run, worktree, 'log', '-1', f'--format=%(trailers:key={_CARRIED_TRAILER},valueonly)', tip,
    )).split()
    if len(trailer) != 1:
        raise _Unmet(f'{refused}: it carries {len(trailer)} {_CARRIED_TRAILER} trailers, not one')
    carried_from = trailer[0]
    if not await CarriedTipLedger(ledger.repo_root, run).names(branch, carried_from):
        raise _Unmet(f'{refused}: no preserved ref names {carried_from}')
    if not await _is_ancestor(run, worktree, base, carried_from):
        raise _Unmet(f'{refused}: the base is not below the preserved tip {carried_from}')
    if await _tree(run, worktree, tip) != await _tree(run, worktree, carried_from):
        raise _Unmet(f'{refused}: its tree is not the tree of the preserved tip {carried_from}')
    parents = (await git_out(run, worktree, 'rev-list', '--parents', '-n1', tip)).split()[1:]
    if len(parents) != 1 or not await _is_ancestor(run, worktree, parents[0], main):
        raise _Unmet(f'{refused}: its parents {", ".join(parents) or "none"} are not one commit on main {main}')
    return CarryEvidence(
        CarryEvidenceKind.CARRIED, branch, worktree, base=base, old_tip=tip, main=parents[0],
        carried_from=carried_from,
    )


#: Each branch's carried-from tips, kept for rollback and forensics:
#: ``<namespace><full_branch>/<tip>`` -> tip.
CARRIED_TIP_REF_NAMESPACE = 'refs/dark-factory/settle-carried/'

#: The trailer a carried commit names its original tip with.
_CARRIED_TRAILER = 'Settle-carried-from'


@dataclass(frozen=True)
class CarriedTipLedger:
    """The original tips of carried branches, one create-only ref each; a ref
    lives no longer than its branch.  *repo_root* may be any checkout."""

    repo_root: Path
    run: GitRunner

    def ref_for(self, full_branch: str, tip: str) -> str:
        return f'{CARRIED_TIP_REF_NAMESPACE}{full_branch}/{tip}'

    async def record(self, full_branch: str, tip: str) -> bool:
        """Preserve *tip* as carried from *full_branch*, create-only; True when
        the ref reads back naming it (an existing ref naming it included)."""
        await self.run(['git', 'update-ref', self.ref_for(full_branch, tip), tip, ''], cwd=self.repo_root)
        return await self.names(full_branch, tip)

    async def names(self, full_branch: str, tip: str) -> bool:
        rc, out, _ = await self.run(
            ['git', 'rev-parse', '--verify', '--quiet', f'{self.ref_for(full_branch, tip)}^{{commit}}'],
            cwd=self.repo_root,
        )
        return rc == 0 and out.strip() == tip

    async def prune_orphans(self) -> tuple[str, ...]:
        """Drop every preserved tip whose branch no longer exists; return those
        branches.  A failed git command is logged, not raised."""
        return await prune_orphaned_records(
            self.run, self.repo_root, CARRIED_TIP_REF_NAMESPACE,
            branch_of=lambda key: key.rpartition('/')[0],
        )


class CarryOutcome(StrEnum):
    COMPLETED = 'completed'
    #: Nothing moved: the branch and the record are as they were.
    REFUSED = 'refused'
    #: The branch moved but a read-back or the record drop failed; the detail
    #: says whether the branch was put back.
    CHECK_FAILED = 'check_failed'


@dataclass(frozen=True)
class TreeCarry:
    """Verdict of carrying *evidence*'s branch onto main; COMPLETED, and only
    it, names the branch's ``new_tip``."""

    outcome: CarryOutcome
    evidence: CarryEvidence
    new_tip: str | None = None
    detail: str = ''

    def __post_init__(self) -> None:
        if (self.outcome is CarryOutcome.COMPLETED) != (self.new_tip is not None):
            raise ValueError(
                f'a {self.outcome} carry of {self.evidence.branch} cannot have new tip {self.new_tip}',
            )


async def carry_resolved_tree_onto_main(
    run: GitRunner, evidence: CarryEvidence, *, ledger: StackBaseLedger, main_ref: str,
) -> TreeCarry:
    """Carry *evidence*'s branch onto the main it merged as one commit of its
    tree, then drop its stack-base record; for CARRIED evidence only drop the
    record.  ValueError for evidence of any other kind."""
    base, old_tip, onto = evidence.base, evidence.old_tip, evidence.main
    carriable = evidence.kind in (CarryEvidenceKind.CARRIABLE, CarryEvidenceKind.CARRIED)
    if not carriable or base is None or old_tip is None or onto is None:
        raise ValueError(
            f'only carriable or carried evidence can be carried; {evidence.branch} is {evidence.kind}',
        )
    span = _Range(
        branch=evidence.branch, worktree=evidence.worktree, onto=onto, base=base, old_tip=old_tip,
    )
    if evidence.kind is CarryEvidenceKind.CARRIED:
        try:
            await _drop_record(ledger, span)
        except (GitReadError, _Unmet) as exc:
            return TreeCarry(CarryOutcome.CHECK_FAILED, evidence, detail=str(exc))
        return TreeCarry(CarryOutcome.COMPLETED, evidence, new_tip=old_tip)
    try:
        new_tip = await _carried_commit(run, ledger.repo_root, span, main_ref=main_ref)
    except (GitReadError, _Unmet) as exc:
        return TreeCarry(CarryOutcome.REFUSED, evidence, detail=str(exc))
    branch_ref = f'refs/heads/{span.branch}'
    rc, _, err = await run(
        ['git', 'update-ref', '-m', 'settle: carry resolved tree', branch_ref, new_tip, old_tip],
        cwd=span.worktree,
    )
    if rc != 0:
        return TreeCarry(
            CarryOutcome.REFUSED, evidence,
            detail=f'{span.branch} is no longer at {old_tip}: {err.strip() or f"exit {rc}"}',
        )
    try:
        await _require_clean_on_branch(run, span.worktree, span.branch)
        head = await _head(run, span.worktree)
        if head != new_tip:
            raise _Unmet(f'HEAD of {span.worktree} is {head}, not the carried tip {new_tip}')
        await _drop_record(ledger, span)
    except (GitReadError, _Unmet) as exc:
        rolled_back = await _roll_carry_back(run, ledger, span, new_tip)
        return TreeCarry(CarryOutcome.CHECK_FAILED, evidence, detail=f'{exc}; {rolled_back}')
    return TreeCarry(CarryOutcome.COMPLETED, evidence, new_tip=new_tip)


async def _carried_commit(run: GitRunner, root: Path, span: _Range, *, main_ref: str) -> str:
    """The one commit of *span*'s old tip's tree on *span.onto*, once the
    original tip is preserved and *main_ref* still holds *span.onto*."""
    carried = CarriedTipLedger(root, run)
    await carried.prune_orphans()
    if not await carried.record(span.branch, span.old_tip):
        raise _Unmet(
            f'the original tip {span.old_tip} could not be preserved as '
            f'{carried.ref_for(span.branch, span.old_tip)}',
        )
    main = (await git_out(run, root, 'rev-parse', '--verify', f'{main_ref}^{{commit}}')).strip()
    if not await _is_ancestor(run, root, span.onto, main):
        raise _Unmet(f'the main {span.onto} {span.branch} merged is not on {main_ref} at {main}')
    tree = await _tree(run, root, span.old_tip)
    new_tip = (await git_out(
        run, root, 'commit-tree', tree, '-p', span.onto,
        '-m', f'Task {span.branch}: own work carried onto main {span.onto[:12]} with its resolved merges of main',
        '-m', f'{_CARRIED_TRAILER}: {span.old_tip}',
    )).strip()
    if await _tree(run, root, new_tip) != tree:
        raise _Unmet(f'the carried commit {new_tip} does not hold the tree {tree} of {span.old_tip}')
    if await _is_ancestor(run, root, span.base, new_tip):
        raise _Unmet(f'the base {span.base} is below the carried commit {new_tip}')
    return new_tip


async def _roll_carry_back(run: GitRunner, ledger: StackBaseLedger, span: _Range, new_tip: str) -> str:
    """Put the branch back on its old tip by compare-and-swap, and a record
    naming no base back on the base; a record naming another base is another
    writer's and is left alone.  Returns the clause saying whether that held."""
    rc, _, err = await run(
        [
            'git', 'update-ref', '-m', 'settle: roll back a carry', f'refs/heads/{span.branch}',
            span.old_tip, new_tip,
        ],
        cwd=span.worktree,
    )
    record = await ledger.read(span.branch)
    if record.state is not StackRecordState.RECORDED:
        record = await ledger.ensure_record(span.branch, span.base)
    branch_clause = (
        f'the branch is back on its old tip {span.old_tip} from {new_tip}' if rc == 0
        else f'putting the branch back on {span.old_tip} FAILED: {err.strip() or f"exit {rc}"}'
    )
    return f'{branch_clause}; the record reads {record.state} {record.base}'


async def _tree(run: GitRunner, cwd: Path, commit: str) -> str:
    return (await git_out(run, cwd, 'rev-parse', '--verify', f'{commit}^{{tree}}')).strip()
