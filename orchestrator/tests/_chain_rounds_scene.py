"""Staging a deep-chain lane scene's merge-chain rounds and reading their records (plans/merge-chain-visibility-prd.md §8.1, §9).

Built on ``_batch_state_scene.py``. A scene's advances and pushes of main are
scripted per call (``scripted``, ``pushing``, ``moving_main``), and three
situations come ready-made:

- ``gate_parking_scene``: the first advanced head parks on its gate for as long as the lane's verifier holds its tree.
- ``dead_base_scene``: a base dies under the verify stacked on it, which ``behind_held_head`` keeps running.
- ``expiring_scene`` with ``expire_chain_holds``: a round's links go back to the merger while its tip still verifies.

The scene's lane writes its round records to the scene's events db; they are
read back through ``EventStore`` and decoded with ``shared.merge_chain``.
``audit_clean`` runs the operator audit,
``scripts/check_chain_round_records.py``, over the same db, which is the end
of every round scene (H21).
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from _batch_state_scene import HoldingTreeVerifier, Running, deep_scene, red_with, running
from _merge_lane_fakes import FakeClock, RestartScene, TreeKeyedRemote, TreeVerdict
from _scene_git import git
from _scripts_loader import load_script
from shared.merge_chain import ChainRecordRejected, ChainRoundSettled, ChainRoundStarted

from orchestrator.config import NarrowMergeGateConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import AdvanceOutcome, GitOps, PushResult
from orchestrator.merge_lane import MergeRequest
from orchestrator.narrow_gate_config import NarrowCommandSet, NarrowGlobalCommands

__all__ = [
    'Advance',
    'BehindHead',
    'MoveOfMain',
    'ScriptedAdvanceGitOps',
    'ScriptedPushGitOps',
    'answering',
    'audit_clean',
    'behind_held_head',
    'dead_base_scene',
    'expire_chain_holds',
    'expiring_scene',
    'gate_parking_scene',
    'lands_code',
    'merge_verify_chain_ids',
    'moving_main',
    'owned_by',
    'pushing',
    'raising',
    'rejected',
    'scripted',
    'settle_of',
    'settled',
    'started',
]

_EVERY_ROW = 100_000
_HOLD_SECS = 1e7
_EPOCH = '1970-01-01T00:00:00+00:00'
_AUDIT = load_script('check_chain_round_records.py', '_check_chain_round_records_in_scenes')


RealAdvance = Callable[[], Awaitable[AdvanceOutcome]]
Advance = Callable[[RealAdvance], Awaitable[AdvanceOutcome]]
"""One scripted ``advance_main``: given the real advance, the outcome to answer with."""


class ScriptedAdvanceGitOps(GitOps):
    """The real GitOps, except that advance call number *n* answers with ``script[n]``, counting from 1."""

    def __init__(self, config: Any, project_root: Any, *, script: Mapping[int, Advance]) -> None:
        super().__init__(config, project_root)
        self.script = dict(script)
        self.advances = 0

    async def advance_main(self, merge_sha: str, *args: Any, **kwargs: Any) -> AdvanceOutcome:
        self.advances += 1
        answer = self.script.get(self.advances)

        async def real() -> AdvanceOutcome:
            return await super(ScriptedAdvanceGitOps, self).advance_main(merge_sha, *args, **kwargs)
        return await (real() if answer is None else answer(real))


def answering(outcome: AdvanceOutcome) -> Advance:
    """An advance that moves nothing and answers *outcome*."""
    async def answer(_real: RealAdvance) -> AdvanceOutcome:
        return outcome
    return answer


def raising(exc: Exception) -> Advance:
    """An advance that moves nothing and raises *exc*."""
    async def answer(_real: RealAdvance) -> AdvanceOutcome:
        raise exc
    return answer


def scripted(scene: RestartScene, script: Mapping[int, Advance]) -> RestartScene:
    """*scene* over a ``ScriptedAdvanceGitOps`` on the same repo."""
    git_ops = ScriptedAdvanceGitOps(scene.git_ops.config, scene.git_ops.project_root, script=script)
    return dataclasses.replace(scene, git_ops=git_ops)


class ScriptedPushGitOps(GitOps):
    """The real GitOps, except that ``push_main`` call number *n* first awaits ``script[n]``, counting from 1.

    A landing pushes main after its CAS and its post-advance gates, so main
    already holds the member whose push is scripted.
    """

    def __init__(self, config: Any, project_root: Any, *, script: Mapping[int, Callable[[], Awaitable[None]]]) -> None:
        super().__init__(config, project_root)
        self.script = dict(script)
        self.pushes = 0

    async def push_main(self) -> PushResult:
        self.pushes += 1
        before = self.script.get(self.pushes)
        if before is not None:
            await before()
        return await super().push_main()


def pushing(scene: RestartScene, script: Mapping[int, Callable[[], Awaitable[None]]]) -> RestartScene:
    """*scene* over a ``ScriptedPushGitOps`` on the same repo."""
    git_ops = ScriptedPushGitOps(scene.git_ops.config, scene.git_ops.project_root, script=script)
    return dataclasses.replace(scene, git_ops=git_ops)


MoveOfMain = Callable[[Path], None]
"""One foreign commit landed on main in the repo at the given root."""


def _lands_file(root: Path, path: str, content: str) -> None:
    """Commit *path* alone: staging everything would also land the lane's live ``.worktrees``."""
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content)
    git(root, 'add', '--', path)
    git(root, 'commit', '-m', f'Foreign landing of {path}')


def lands_code(root: Path) -> None:
    """A move of main by a Python file no request touches."""
    _lands_file(root, 'foreign/module.py', 'X = 1\n')


def _lands_docs(root: Path) -> None:
    _lands_file(root, 'docs/note.md', 'A note.\n')


def moving_main(scene: RestartScene, move: MoveOfMain) -> RestartScene:
    """*scene*, where *move* lands under the lane's first advance of main, so that advance finds main moved."""
    async def moved_first(real: RealAdvance) -> AdvanceOutcome:
        move(scene.git_ops.project_root)
        return await real()
    return scripted(scene, {1: moved_first})


def gate_parking_scene(tmp_path: Path) -> RestartScene:
    """A deep scene whose first advanced head parks on its gate, in lane state ``gate_reverify``.

    Main moves under that advance by a docs file, so the gate runs its docs
    check inline, on the lane's verifier, over the head's own tree alone. A
    ``HoldingTreeVerifier`` holding that tree parks the gate; its verdict ends it.
    """
    docs_gate = NarrowMergeGateConfig(
        enabled=True, reverify_docs_delta=True, docs_paths=['docs/**'],
        global_commands=NarrowGlobalCommands(docs=NarrowCommandSet(test_command='true')),
    )
    return moving_main(deep_scene(tmp_path, narrow_merge_gate=docs_gate), _lands_docs)


def dead_base_scene(tmp_path: Path) -> RestartScene:
    """A deep scene whose first advanced head lands rebased with no re-verify.

    Main moves under that advance by a disjoint file, and this scene's gate
    trusts disjointness. The commit the head verified as is then a dead base,
    so the verdict of whatever is stacked on it is voided at adoption.
    """
    trusting = deep_scene(
        tmp_path, merge_verify_breadth='scoped', merge_disjoint_skip_requires_verified_drift=False,
    )
    return moving_main(trusting, lands_code)


def expiring_scene(tmp_path: Path) -> RestartScene:
    """A deep scene whose chain holds expire only once ``expire_chain_holds`` moves the lane clock past them."""
    scene = deep_scene(tmp_path)
    deep = scene.config.merge_deep.model_copy(update={'chain_reservation_timeout_secs': _HOLD_SECS})
    return dataclasses.replace(scene, config=scene.config.model_copy(update={'merge_deep': deep}))


async def expire_chain_holds(run: Running, clock: FakeClock) -> None:
    """Move *clock* past the deadline of every chain hold of an ``expiring_scene``, and wait until the lane has let go."""
    clock.mono += 2 * _HOLD_SECS
    await run.run.until(lambda: not run.lane.snapshot()['chain_reservations'], label='the chain holds expired')


@dataclasses.dataclass(frozen=True)
class BehindHead:
    """A running ``behind_held_head`` lane, and the events that release its two held verifies."""

    run: Running
    release_head: asyncio.Event
    release_batch: asyncio.Event


def _files(requests: Sequence[MergeRequest]) -> frozenset[str]:
    return frozenset(f'{request.task_id}.txt' for request in requests)


@contextlib.asynccontextmanager
async def behind_held_head(
    scene: RestartScene, head: Sequence[MergeRequest], batch: Sequence[MergeRequest],
    *, head_verdict: TreeVerdict, **lane_kwargs: Any,
) -> AsyncIterator[BehindHead]:
    """A lane over *scene* where *batch* is stacked on the unlanded *head*, yielded with both verifies held.

    The head verifies with *head_verdict* on the remote ``head-host``; the
    batch's tree, head included, verifies green on the local host. Speculation
    depth is 2 unless *lane_kwargs* name it.
    """
    head_files = _files(head)
    stacked_files = head_files | _files(batch)
    head_entered, release_head = asyncio.Event(), asyncio.Event()
    remote = TreeKeyedRemote(
        'head-host', scene.git_ops.project_root, verdict=head_verdict,
        hold=lambda files: files == head_files, release=release_head, entered=head_entered,
    )
    verifier = HoldingTreeVerifier(red_with(), hold=lambda files: files == stacked_files)
    settings = {'speculation_depth': 2, 'remote_runners': [remote], **lane_kwargs}
    async with running(scene, verifier, **settings) as run:
        run.put(*head)
        await run.run.reaches(head_entered, label="the head's verify held on the remote", unresolved=head)
        run.put(*batch)
        await run.run.reaches(
            verifier.entered, label="the stacked batch's verify held locally", unresolved=(*head, *batch),
        )
        yield BehindHead(run, release_head, verifier.release)


def _data(scene: RestartScene, event_type: EventType) -> list[dict[str, Any]]:
    rows = scene.events('reader').fetch_events_after([event_type], 0, _EVERY_ROW)
    return [row['data'] for row in rows]


def started(scene: RestartScene) -> list[ChainRoundStarted]:
    """Every round the scene's lanes minted, oldest first."""
    return [ChainRoundStarted.from_event_data(data) for data in _data(scene, EventType.merge_chain_round_started)]


def settled(scene: RestartScene) -> list[ChainRoundSettled]:
    """Every round settle the scene's lanes wrote, oldest first."""
    return [ChainRoundSettled.from_event_data(data) for data in _data(scene, EventType.merge_chain_round_settled)]


def rejected(scene: RestartScene) -> list[ChainRecordRejected]:
    """Every round record the scene's lanes refused, oldest first."""
    return [ChainRecordRejected.from_event_data(data) for data in _data(scene, EventType.merge_chain_record_rejected)]


def owned_by(scene: RestartScene, task_id: str) -> list[ChainRoundStarted]:
    """The rounds *task_id* owned, oldest first."""
    return [record for record in started(scene) if record.owner.task_id == task_id]


def settle_of(scene: RestartScene, chain_id: str) -> ChainRoundSettled:
    """Round *chain_id*'s one settle; fails when it has none or more than one."""
    (settle,) = (record for record in settled(scene) if record.chain_id == chain_id)
    return settle


def merge_verify_chain_ids(scene: RestartScene, task_id: str) -> list[str | None]:
    """The ``chain_id`` of every merge_verify row of a verify *task_id* owned, oldest first."""
    rows = scene.events('reader').fetch_events_after([EventType.merge_verify], 0, _EVERY_ROW)
    return [row['data']['chain_id'] for row in rows if row['task_id'] == task_id]


def audit_clean(scene: RestartScene) -> None:
    """The operator audit over the scene's events db finds every round record sound (H21)."""
    code = _AUDIT.main(['--runs-db', str(scene.events_db), '--since', _EPOCH])
    assert code == 0, f'check_chain_round_records.py exited {code} over {scene.events_db}'
