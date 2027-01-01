"""Reading a deep-chain lane scene's merge-chain round records (task 10759, plans/merge-chain-visibility-prd.md §8.1).

Built on ``_batch_state_scene.py``: a scene's lane writes its round records to
the scene's events db, and these helpers read them back through
``EventStore`` and decode them with ``shared.merge_chain``. ``audit_clean``
runs the operator audit, ``scripts/check_chain_round_records.py``, over the
same db, which is the end of every round scene (H21).
"""
from __future__ import annotations

import dataclasses
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from _merge_lane_fakes import RestartScene
from _scripts_loader import load_script
from shared.merge_chain import ChainRecordRejected, ChainRoundSettled, ChainRoundStarted

from orchestrator.event_store import EventType
from orchestrator.git_ops import AdvanceOutcome, GitOps, PushResult

__all__ = [
    'Advance',
    'ScriptedAdvanceGitOps',
    'ScriptedPushGitOps',
    'answering',
    'audit_clean',
    'raising',
    'scripted',
    'merge_verify_chain_ids',
    'owned_by',
    'pushing',
    'rejected',
    'settle_of',
    'settled',
    'started',
]

_EVERY_ROW = 100_000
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
