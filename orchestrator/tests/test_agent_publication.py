"""Carrying out a journaled publication that can be interrupted anywhere (remote-agent-workers-prd.md §4, task 15642)."""

from __future__ import annotations

import dataclasses
import hashlib
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from _agent_attempt_fakes import LOST, RETRY
from _agent_recovery_rig import ControllerDied, RecoveryScene, rig, scene, worker_host

from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    HoldReason,
    LeaseRefused,
    Owner,
    PublicationPlanned,
    Refusal,
)
from orchestrator.agent_ledger import AgentLedger, Applied
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_publication import FileChange, PublicationConflict, carry_out

__all__ = ['rig', 'scene', 'worker_host']

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

S = AttemptState


def _image(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


@dataclass
class _Workstation:
    """Where a result of three files is, and the three places it belongs: one is new, two hold something already."""

    root: Path

    def __post_init__(self) -> None:
        for name in ('a', 'b', 'c'):
            source = self.root / 'result' / name
            source.parent.mkdir(exist_ok=True)
            source.write_text(f'new {name}')
        for name in ('b', 'c'):
            self.at(name).parent.mkdir(exist_ok=True, parents=True)
            self.at(name).write_text(f'old {name}')

    def at(self, name: str) -> Path:
        return self.root / 'lane' / f'for-{name}'

    def changes(self, kind: type[FileChange] = FileChange, **fields: Any) -> tuple[FileChange, ...]:
        return tuple(
            kind(target=f'file/{name}', source=self.root / 'result' / name, path=self.at(name), mode=0o640, **fields)
            for name in ('a', 'b', 'c'))

    def holds(self) -> dict[str, str | None]:
        return {name: self.at(name).read_text() if self.at(name).exists() else None for name in ('a', 'b', 'c')}


_BEFORE = {'a': None, 'b': 'old b', 'c': 'old c'}
_AFTER = {'a': 'new a', 'b': 'new b', 'c': 'new c'}


@pytest.fixture
def workstation(tmp_path: Path) -> _Workstation:
    root = tmp_path / 'workstation'
    root.mkdir()
    return _Workstation(root)


@dataclass
class _Life:
    """One run of this process, which ends at the point it is told."""

    ends_at: int | None = None
    passed: int = 0
    plans: int = 0

    def point(self) -> None:
        if self.passed == self.ends_at:
            raise ControllerDied
        self.passed += 1


class _MortalLedger(AgentLedger):
    life: _Life

    async def apply(self, ref: RequestRef, event: AttemptEvent, *, by: Owner) -> Applied:
        self.life.point()
        applied = await super().apply(ref, event, by=by)
        self.life.plans += isinstance(event, PublicationPlanned)
        self.life.point()
        return applied


@dataclass(frozen=True)
class _MortalChange(FileChange):
    life: _Life
    made: list[str]

    def make(self) -> None:
        self.life.point()
        self.made.append(self.target)
        super().make()
        self.life.point()


async def _staged(scene: RecoveryScene, by: Owner) -> AttemptRecord:
    record = await scene.journaled(S.STAGED)
    if by is Owner.RECOVERY:
        record = (await scene.ledger.apply(record.ref, LOST, by=by)).record
    return record


@pytest.mark.parametrize('by', [Owner.WORKFLOW, Owner.RECOVERY])
async def test_every_change_is_planned_then_made_then_journaled(
    scene: RecoveryScene, workstation: _Workstation, by: Owner,
) -> None:
    record = await _staged(scene, by)
    ledger = scene.ledger
    witnessed: list[tuple[str, tuple[str, ...]]] = []

    @dataclass(frozen=True)
    class Watched(FileChange):
        def make(self) -> None:
            [now] = ledger.snapshot_now().attempts
            witnessed.append((self.target, tuple(step.target for step in now.unpublished_steps)))
            super().make()

    record = await carry_out(ledger, record, workstation.changes(Watched), by=by)

    assert witnessed == [
        ('file/a', ('file/a', 'file/b', 'file/c')), ('file/b', ('file/b', 'file/c')), ('file/c', ('file/c',))]
    assert workstation.holds() == _AFTER
    assert stat.S_IMODE(workstation.at('a').stat().st_mode) == 0o640
    assert sorted(path.name for path in workstation.at('a').parent.iterdir()) == ['for-a', 'for-b', 'for-c']
    assert record == await scene.again(record)
    assert (record.state, record.owner, record.unpublished_steps) == (S.PUBLISHING, by, ())
    assert record.publication is not None
    assert [(step.before, step.after) for step in record.publication.steps] == [
        (None, _image('new a')), (_image('old b'), _image('new b')), (_image('old c'), _image('new c'))]


@pytest.mark.parametrize('point', range(14))
async def test_one_interrupted_anywhere_is_finished_without_repeating_anything(
    scene: RecoveryScene, workstation: _Workstation, point: int,
) -> None:
    record = await _staged(scene, Owner.RECOVERY)
    lives, made = [_Life(ends_at=point), _Life()], []

    async def live(life: _Life) -> AttemptRecord:
        ledger = _MortalLedger(scene.ledger.db_path, wall_time_source=scene.clock, policy=scene.policy)
        ledger.life = life
        return await carry_out(
            ledger, await ledger.attempt(record.ref), workstation.changes(_MortalChange, life=life, made=made),
            by=Owner.RECOVERY)

    with pytest.raises(ControllerDied):
        await live(lives[0])
    finished = await live(lives[1])

    assert workstation.holds() == _AFTER
    assert made == ['file/a', 'file/b', 'file/c']
    assert sum(life.plans for life in lives) == 1
    assert (finished.state, finished.unpublished_steps) == (S.PUBLISHING, ())


async def test_the_points_of_an_interruption_are_all_there_are(
    scene: RecoveryScene, workstation: _Workstation,
) -> None:
    record, life = await _staged(scene, Owner.RECOVERY), _Life()
    ledger = _MortalLedger(scene.ledger.db_path, wall_time_source=scene.clock, policy=scene.policy)
    ledger.life = life
    await carry_out(ledger, record, workstation.changes(_MortalChange, life=life, made=[]), by=Owner.RECOVERY)
    assert life.passed == 14


class TestAConflict:
    async def _in_conflict(
        self, scene: RecoveryScene, workstation: _Workstation, by: Owner,
    ) -> tuple[AttemptRecord, PublicationConflict]:
        """An attempt whose second target changed after the plan was made."""
        record = await _staged(scene, by)

        @dataclass(frozen=True)
        class Meddling(FileChange):
            def make(self) -> None:
                super().make()
                workstation.at('b').write_text('somebody else')

        first, *others = workstation.changes()
        meddling = Meddling(**{field.name: getattr(first, field.name) for field in dataclasses.fields(first)})
        with pytest.raises(PublicationConflict) as conflict:
            await carry_out(scene.ledger, record, (meddling, *others), by=by)
        return await scene.again(record), conflict.value

    @pytest.mark.parametrize('by', [Owner.WORKFLOW, Owner.RECOVERY])
    async def test_stops_the_publication_and_holds_the_attempt(
        self, scene: RecoveryScene, workstation: _Workstation, by: Owner,
    ) -> None:
        record, conflict = await self._in_conflict(scene, workstation, by)

        assert workstation.holds() == {'a': 'new a', 'b': 'somebody else', 'c': 'old c'}
        assert (record.state, record.owner, record.published) == (S.HELD, Owner.RECOVERY, ('file/a',))
        hold = record.require_hold()
        assert hold.cause.reason is HoldReason.PUBLICATION_CONFLICT
        for fact in ('file/b', _image('old b'), _image('new b'), _image('somebody else')):
            assert fact in hold.cause.detail
        assert hold.cause.detail in str(conflict)

    async def test_is_planned_again_from_what_is_there_once_an_operator_orders_it(
        self, scene: RecoveryScene, workstation: _Workstation,
    ) -> None:
        record, _ = await self._in_conflict(scene, workstation, Owner.RECOVERY)
        record = (await scene.ledger.apply(record.ref, RETRY, by=Owner.OPERATOR)).record

        record = await carry_out(scene.ledger, record, workstation.changes(), by=Owner.RECOVERY)

        assert workstation.holds() == _AFTER
        assert record.publication is not None
        assert [step.before for step in record.publication.steps] == [
            _image('new a'), _image('somebody else'), _image('old c')]
        assert (record.state, record.unpublished_steps) == (S.PUBLISHING, ())


@pytest.mark.parametrize('state', [S.STAGED, S.PUBLISHING])
@pytest.mark.parametrize(('owner', 'by'), [(Owner.WORKFLOW, Owner.RECOVERY), (Owner.RECOVERY, Owner.WORKFLOW)])
async def test_who_does_not_own_the_attempt_changes_nothing(
    scene: RecoveryScene, workstation: _Workstation, state: AttemptState, owner: Owner, by: Owner,
) -> None:
    seen = record = await scene.journaled(S.STAGED)
    if owner is Owner.RECOVERY:
        record = (await scene.ledger.apply(record.ref, LOST, by=Owner.RECOVERY)).record
    if state is S.PUBLISHING:
        planned = PublicationPlanned(steps=tuple(change.step() for change in workstation.changes()))
        record = (await scene.ledger.apply(record.ref, planned, by=owner)).record

    for known in (record, seen):
        with pytest.raises(LeaseRefused) as refused:
            await carry_out(scene.ledger, known, workstation.changes(), by=by)
        assert refused.value.code is Refusal.NOT_OWNER
    assert workstation.holds() == _BEFORE
    assert await scene.again(record) == record


async def test_nothing_to_change_is_a_publication_too(scene: RecoveryScene) -> None:
    record = await carry_out(scene.ledger, await _staged(scene, Owner.WORKFLOW), (), by=Owner.WORKFLOW)
    assert (record.state, record.unpublished_steps) == (S.PUBLISHING, ())


async def test_what_was_planned_and_is_no_longer_wanted_is_planned_anew(
    scene: RecoveryScene, workstation: _Workstation,
) -> None:
    """A checkout can be gone, or have moved on, between the plan and the restart that continues it."""
    record = await _staged(scene, Owner.RECOVERY)
    changes = workstation.changes()
    planned = PublicationPlanned(steps=tuple(change.step() for change in changes))
    record = (await scene.ledger.apply(record.ref, planned, by=Owner.RECOVERY)).record

    record = await carry_out(scene.ledger, record, changes[:1], by=Owner.RECOVERY)

    assert workstation.holds() == {**_BEFORE, 'a': 'new a'}
    assert (record.state, record.published, record.unpublished_steps) == (S.PUBLISHING, ('file/a',), ())
