"""Whether a branch's own commits conflict when replayed onto main, and the
durable record of that fact (task 14698).

A start on queued work for a task that already has a branch re-stacks the
branch's own commits onto a base made from main and the tips of unlanded work.
When that re-stack stops on a conflict, the conflict is either with the
unlanded work, which another holder set may avoid, or with main itself, which
no holder set avoids.  :func:`probe_main_replay` tells the two apart.  It
replays the commits the re-stack replays onto main, in the object store only:
the cut rule is ``branch_stack.py::own_work_upstream`` and the per-commit
replay ``branch_stack.py::replay_in_object_store``.  When those commits sit on
an unlanded recorded base whose edges are recorded, the replay is onto main
merged with that base (task 15310): a later start is built on that work again
while its task is sealed, so a conflict only for want of it is no conflict
with main (plans/start-on-queued-work-prd.md section 5.5).  A conflict there
is a :class:`MainReplayConflict`, the verdict.  A probe that cannot answer is
:class:`ProbeUnknown`, never a verdict.

A verdict depends on three inputs: the branch tip, its stack-base record, and
main's blob at each conflicted path.  The base a replay carries follows from
the record, because a base's edges are written once.  :func:`inputs_moved`
re-reads only those inputs, so a caller re-probes only when one of them moved.

:class:`MainReplayConflictLedger` keeps one verdict per branch, as a ref under
:data:`MAIN_REPLAY_CONFLICT_REF_NAMESPACE` naming a commit whose parent is the
verdict's tip and whose message is the verdict as one line of JSON.  A
record lives no longer than its branch, by the shared
``orchestrator/src/orchestrator/ref_ledger.py`` mechanics.

INV-15 (a), restored (plans/start-on-queued-work-prd.md section 5.5): a
confirmed conflict is restored from the ledger under that namespace.  Nothing
here is kept in memory.  The scheduler-owned policy that reads the ledger is
``orchestrator/src/orchestrator/queued_work_main_conflicts.py::MainConflicts``.

Layering: this module imports branch_stack and ref_ledger only, never git_ops,
the scheduler or the harness; the git runner is injected.
"""

from __future__ import annotations

import json
import logging
import math
from collections.abc import Mapping
from dataclasses import dataclass, fields
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Final

from pydantic import TypeAdapter

from orchestrator.branch_stack import (
    StackBaseLedger,
    StackBaseRead,
    StackRecordState,
    TreeMergeOutcome,
    merge_in_object_store,
    own_work_upstream,
    replay_in_object_store,
    require_full_sha,
)
from orchestrator.ref_ledger import (
    GitReadError,
    GitRunner,
    git_out,
    prune_orphaned_records,
)

logger = logging.getLogger(__name__)

#: A branch with more own commits than this is not probed: the answer is unknown.
MAX_PROBED_COMMITS = 100

MAIN_REPLAY_CONFLICT_REF_NAMESPACE = 'refs/dark-factory/main-replay-conflict/'


@dataclass(frozen=True)
class MainReplayConflict:
    """*branch*'s commits after *upstream*, replayed onto *main* (merged with
    *record_base* when the probe carried it), stop at *commit* on *paths*.
    *tip* and *record_base* (None: no stack-base record) are the branch as
    probed; *main_blobs* maps each path to main's blob there, None where main
    has none.  *confirmed_at* is the wall-clock time of the real refusal that
    confirmed it."""

    branch: str
    tip: str
    record_base: str | None
    upstream: str
    main: str
    commit: str
    paths: tuple[str, ...]
    main_blobs: Mapping[str, str | None]
    confirmed_at: float

    def __post_init__(self) -> None:
        if not self.branch:
            raise ValueError('a main replay conflict names its branch')
        for what in ('tip', 'upstream', 'main', 'commit'):
            require_full_sha(getattr(self, what), f'a main replay conflict {what}')
        if self.record_base is not None:
            require_full_sha(self.record_base, 'a main replay conflict record_base')
        if not self.paths:
            raise ValueError('a main replay conflict paths names at least one path')
        if set(self.main_blobs) != set(self.paths):
            raise ValueError(
                f'a main replay conflict main_blobs maps {sorted(self.main_blobs)}, '
                f'not its paths {sorted(self.paths)}',
            )
        for blob in self.main_blobs.values():
            if blob is not None:
                require_full_sha(blob, 'a main replay conflict main_blobs value')
        if not math.isfinite(self.confirmed_at):
            raise ValueError(f'a main replay conflict confirmed_at is {self.confirmed_at}')
        object.__setattr__(self, 'paths', tuple(self.paths))
        object.__setattr__(self, 'main_blobs', MappingProxyType(dict(self.main_blobs)))

    def to_json(self) -> str:
        """The verdict as one line of JSON."""
        wire = {field.name: getattr(self, field.name) for field in fields(self)}
        wire['main_blobs'] = dict(self.main_blobs)
        return json.dumps(wire, sort_keys=True, separators=(',', ':'))

    @classmethod
    def from_json(cls, text: str) -> MainReplayConflict:
        """The verdict *text* holds; ValueError naming the field that is wrong."""
        return _VERDICT_WIRE.validate_json(text)


_VERDICT_WIRE: Final = TypeAdapter(MainReplayConflict)


@dataclass(frozen=True)
class ProbeClean:
    """The own commits replay onto main without a conflict."""


@dataclass(frozen=True)
class ProbeNoBranch:
    """The branch does not resolve."""


@dataclass(frozen=True)
class ProbeUnknown:
    """The probe has no answer; *detail* says why."""

    detail: str


ProbeAnswer = MainReplayConflict | ProbeClean | ProbeNoBranch | ProbeUnknown


async def probe_main_replay(
    run: GitRunner, repo_root: Path, *,
    branch: str, main_ref: str, ledger: StackBaseLedger, max_commits: int, now: float,
) -> ProbeAnswer:
    """Do *branch*'s own commits conflict when replayed onto *main_ref*?

    The replay is onto *main_ref* alone, or onto *main_ref* merged with the
    recorded base when the own commits sit on that unlanded base and its
    edges are recorded.  Main and that base not merging, or edges that do
    not read, is :class:`ProbeUnknown`.

    *main_ref* is pinned once.  A verdict is returned only when the tip, the
    stack-base record and *main_ref* read the same after the replay as before
    it; anything else that stops the probe, a git failure included, is
    :class:`ProbeUnknown`.  Nothing moves: no ref, index or worktree.
    """
    try:
        return await _probe(
            run, repo_root, branch=branch, main_ref=main_ref, ledger=ledger,
            max_commits=max_commits, now=now,
        )
    except (GitReadError, OSError) as exc:
        return ProbeUnknown(str(exc))


async def _probe(
    run: GitRunner, repo_root: Path, *,
    branch: str, main_ref: str, ledger: StackBaseLedger, max_commits: int, now: float,
) -> ProbeAnswer:
    main = await _commit_of(run, repo_root, main_ref)
    tip = await _branch_tip(run, repo_root, branch)
    if tip is None:
        return ProbeNoBranch()
    record = await ledger.read(branch)
    if record.state is StackRecordState.UNREADABLE:
        return ProbeUnknown(f'the stack-base record of {branch} is unreadable: {record.detail}')
    upstream = await own_work_upstream(run, repo_root, tip=tip, main=main, record=record)
    onto = await _replay_target(
        run, repo_root, main=main, record=record, upstream=upstream, ledger=ledger,
    )
    if isinstance(onto, ProbeUnknown):
        return onto
    replay = await replay_in_object_store(
        run, repo_root, onto=onto, upstream=upstream, tip=tip, max_commits=max_commits,
    )
    if replay.outcome is TreeMergeOutcome.CLEAN:
        return ProbeClean()
    if replay.outcome is TreeMergeOutcome.UNKNOWN or replay.commit is None:
        return ProbeUnknown(replay.detail)
    main_blobs = await _blobs_at(run, repo_root, main, replay.conflicted_paths)
    unmoved = (
        await _branch_tip(run, repo_root, branch) == tip
        and await ledger.read(branch) == record
        and await _commit_of(run, repo_root, main_ref) == main
    )
    if not unmoved:
        return ProbeUnknown(f'{branch}, its stack-base record or {main_ref} moved while probed')
    return MainReplayConflict(
        branch=branch, tip=tip, record_base=record.base, upstream=upstream, main=main,
        commit=replay.commit, paths=replay.conflicted_paths, main_blobs=main_blobs,
        confirmed_at=now,
    )


async def _replay_target(
    run: GitRunner, repo_root: Path, *,
    main: str, record: StackBaseRead, upstream: str, ledger: StackBaseLedger,
) -> str | ProbeUnknown:
    """The commit the own work after *upstream* replays onto: *main*, or
    *main* merged in the object store with the recorded base when the own
    work sits on it and its edges are recorded."""
    base = record.base
    if base is None or upstream == main:
        return main
    edges = await ledger.edges_of(base)
    if edges.state is StackRecordState.UNREADABLE:
        return ProbeUnknown(f'the edges of the recorded base {base} are unreadable: {edges.detail}')
    if edges.state is StackRecordState.ABSENT:
        return main
    merged = await merge_in_object_store(run, repo_root, ours=main, theirs=base)
    if merged.outcome is TreeMergeOutcome.CONFLICT:
        conflicted = ', '.join(merged.conflicted_paths)
        return ProbeUnknown(f'main {main} and the recorded base {base} do not merge: {conflicted}')
    if merged.outcome is not TreeMergeOutcome.CLEAN or merged.tree is None:
        return ProbeUnknown(
            f'main {main} and the recorded base {base} could not be merged: {merged.detail}',
        )
    return (await git_out(
        run, repo_root, 'commit-tree', merged.tree, '-p', main, '-p', base,
        '-m', 'replay probe target',
    )).strip()


class InputsCheck(StrEnum):
    UNCHANGED = 'unchanged'
    MOVED = 'moved'
    UNKNOWN = 'unknown'


async def inputs_moved(
    run: GitRunner, repo_root: Path, verdict: MainReplayConflict, *,
    ledger: StackBaseLedger, main_ref: str,
) -> InputsCheck:
    """Has any input *verdict* depends on moved: the branch tip, its stack-base
    record, or *main_ref*'s blob at a conflicted path?  UNKNOWN when a read
    fails."""
    try:
        tip = await _branch_tip(run, repo_root, verdict.branch)
        record = await ledger.read(verdict.branch)
        main_blobs = await _blobs_at(run, repo_root, main_ref, verdict.paths)
    except (GitReadError, OSError):
        return InputsCheck.UNKNOWN
    if record.state is StackRecordState.UNREADABLE:
        return InputsCheck.UNKNOWN
    unchanged = (
        tip == verdict.tip
        and record.base == verdict.record_base
        and main_blobs == dict(verdict.main_blobs)
    )
    return InputsCheck.UNCHANGED if unchanged else InputsCheck.MOVED


async def _commit_of(run: GitRunner, repo_root: Path, ref: str) -> str:
    return (await git_out(run, repo_root, 'rev-parse', '--verify', f'{ref}^{{commit}}')).strip()


async def _branch_tip(run: GitRunner, repo_root: Path, branch: str) -> str | None:
    """*branch*'s tip; None when it does not resolve.  GitReadError when git fails."""
    command = ('git', 'rev-parse', '--verify', '--quiet', f'refs/heads/{branch}^{{commit}}')
    rc, out, err = await run(list(command), cwd=repo_root)
    if rc == 0:
        return out.strip()
    if rc == 1 and not err.strip():
        return None
    raise GitReadError(command, err or f'exited {rc}')


async def _blobs_at(
    run: GitRunner, repo_root: Path, commit: str, paths: tuple[str, ...],
) -> dict[str, str | None]:
    """Each of *paths* mapped to its object in *commit*, None where it has none."""
    listing = await git_out(run, repo_root, 'ls-tree', '-z', commit, '--', *paths)
    found: dict[str, str] = {}
    for entry in filter(None, listing.split('\x00')):
        meta, _, path = entry.partition('\t')
        found[path] = meta.split()[2]
    return {path: found.get(path) for path in paths}


@dataclass(frozen=True)
class LedgerRead:
    """Every verdict the ledger holds, by full branch name, and the branches
    whose record does not read as a verdict."""

    verdicts: Mapping[str, MainReplayConflict]
    unreadable: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'verdicts', MappingProxyType(dict(self.verdicts)))


@dataclass(frozen=True)
class MainReplayConflictLedger:
    """One ref per branch: ``<namespace><full_branch>`` -> a commit whose
    parent is the verdict's tip and whose message is the verdict's JSON."""

    repo_root: Path
    run: GitRunner

    def ref_for(self, full_branch: str) -> str:
        return f'{MAIN_REPLAY_CONFLICT_REF_NAMESPACE}{full_branch}'

    async def record(self, verdict: MainReplayConflict) -> bool:
        """Record *verdict*, replacing any earlier one for its branch.  False
        when it was not written, which is logged.  Never raises."""
        try:
            rc, out, err = await self.run(
                [
                    'git', 'commit-tree', f'{verdict.tip}^{{tree}}', '-p', verdict.tip,
                    '-m', verdict.to_json(),
                ],
                cwd=self.repo_root,
            )
            if rc == 0:
                rc, _, err = await self.run(
                    ['git', 'update-ref', self.ref_for(verdict.branch), out.strip()],
                    cwd=self.repo_root,
                )
        except OSError as exc:
            rc, err = -1, str(exc)
        if rc != 0:
            logger.warning(
                'Could not record the main replay conflict of %s: %s', verdict.branch, err.strip(),
            )
        return rc == 0

    async def read_all(self) -> LedgerRead:
        """Every record, in one listing.  A record that does not read as a
        verdict for its own branch is logged and reported unreadable.  Raises
        :class:`GitReadError` when the listing fails."""
        verdicts: dict[str, MainReplayConflict] = {}
        unreadable: list[str] = []
        for row in await self._rows(MAIN_REPLAY_CONFLICT_REF_NAMESPACE):
            try:
                verdicts[row.branch] = row.verdict()
            except ValueError as exc:
                logger.warning(
                    'The main replay conflict record %s is unreadable: %s', self.ref_for(row.branch), exc,
                )
                unreadable.append(row.branch)
        return LedgerRead(verdicts=verdicts, unreadable=tuple(unreadable))

    async def forget(self, verdict: MainReplayConflict) -> bool:
        """Drop the record of *verdict*'s branch while it still holds *verdict*,
        so a verdict recorded for the branch meanwhile survives.  True once the
        ledger no longer holds *verdict*; False when git failed or the record
        changed between the read and the delete, which is logged.  Never raises."""
        ref = self.ref_for(verdict.branch)
        try:
            held = [row for row in await self._rows(ref) if row.branch == verdict.branch]
            if not held or not held[0].holds(verdict):
                return True
            rc, _, err = await self.run(['git', 'update-ref', '-d', ref, held[0].commit], cwd=self.repo_root)
        except (GitReadError, OSError) as exc:
            rc, err = -1, str(exc)
        if rc != 0:
            logger.warning('Could not drop the main replay conflict record %s: %s', ref, err.strip())
        return rc == 0

    async def _rows(self, pattern: str) -> list[_LedgerRow]:
        listing = await git_out(
            self.run, self.repo_root, 'for-each-ref',
            '--format=%(refname)%00%(objectname)%00%(objecttype)%00%(contents:subject)',
            pattern,
        )
        rows: list[_LedgerRow] = []
        for line in filter(None, listing.splitlines()):
            refname, commit, object_type, message = line.split('\x00', 3)
            rows.append(_LedgerRow(
                refname.removeprefix(MAIN_REPLAY_CONFLICT_REF_NAMESPACE), commit, object_type, message,
            ))
        return rows

    async def prune_orphans(self) -> tuple[str, ...]:
        """Drop every record whose branch no longer exists; return those branches."""
        return await prune_orphaned_records(
            self.run, self.repo_root, MAIN_REPLAY_CONFLICT_REF_NAMESPACE, branch_of=lambda key: key,
        )


@dataclass(frozen=True)
class _LedgerRow:
    """One record as listed: its branch, the object its ref names, and that
    object's type and message."""

    branch: str
    commit: str
    object_type: str
    message: str

    def verdict(self) -> MainReplayConflict:
        """The verdict the record holds; ValueError when it holds none for its own branch."""
        if self.object_type != 'commit':
            raise ValueError(f'it names a {self.object_type}, not a commit')
        verdict = MainReplayConflict.from_json(self.message)
        if verdict.branch != self.branch:
            raise ValueError(f'it holds the verdict of {verdict.branch}')
        return verdict

    def holds(self, verdict: MainReplayConflict) -> bool:
        try:
            return self.verdict() == verdict
        except ValueError:
            return False
