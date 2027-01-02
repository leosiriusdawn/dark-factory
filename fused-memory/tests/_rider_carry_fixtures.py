"""Hosts, held riders and carries on the real submit stack, for the suites on how a carry ends.

Contract: plans/followup-riders-prd.md §3 decisions 9-12 and 18, §4.5. ``rider_world`` puts
``_submit_stack.built_stack`` on a real git repository, so a ``merged`` done write passes the real
provenance gates, and drives everything through the public MCP tools:

    async def test_...(world: RiderWorld):
        host = await world.file_host()
        rider = await world.file_rider('Tidy a')
        await world.carry(host, rider)
        sha = world.commit_on_main()
        await world.land(host, sha)

Import the fixtures in the explicit re-export form (``_submit_stack``'s module docstring);
``world`` needs ``curator_creates`` and ``passthrough_main_checkout`` beside it:

    from _rider_carry_fixtures import RiderWorld
    from _rider_carry_fixtures import rider_guard as rider_guard
    from _rider_carry_fixtures import world as world
    from _submit_stack import curator_creates as curator_creates
    from _submit_stack import passthrough_main_checkout as passthrough_main_checkout

A module using ``world`` is ``pytest.mark.medium``: the repository is made by real git.

``refusing`` and ``losing`` inject a store fault on one row with a SQLite trigger opened on its own
connection: ``refusing`` aborts the update, ``losing`` skips it without an error, so only a
read-back can tell. ``unjournaled`` loses one task's events of one type instead, and no row.
"""

from __future__ import annotations

import itertools
import json
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiosqlite
import pytest
import pytest_asyncio
from _fm_git_repos import _init_git_repo, git_stdout
from _submit_stack import Stack, built_stack
from shared.followup_hold_records import FOLLOWUP_HOLD_METADATA_KEY
from shared.followup_items import FOLLOWUP_ITEMS_METADATA_KEY, item_key
from shared.project_layout import tasks_db
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    RIDER_OF_METADATA_KEY,
    RiderRelease,
    RiderReleaseReason,
)

from fused_memory.middleware.followup_hold import (
    register_promotion_guard,
    unregister_promotion_guard,
)
from fused_memory.middleware.rider_carry import rider_promotion_guard
from fused_memory.models.reconciliation import EventType, ReconciliationEvent

HOST_TEXT = 'The host an implementer works on.'
HOST_DETAILS = 'Host details'
CARRY_STAMPS = frozenset({'carried_at', 'merged_keys', 'waited_on_host', 'deliverable_at', 'deferred_promotion'})
_ORIGIN = '101'


@dataclass
class RiderWorld:
    stack: Stack
    _faults: Iterator[int] = field(default_factory=itertools.count)

    @property
    def root(self) -> str:
        return self.stack.root

    async def file_host(self, title: str = 'Ship the retry budget', **metadata: Any) -> int:
        """An unheld medium task whose declared file exists, so no done write trips the phantom-done gate."""
        return int(await self.stack.file_normal(
            title=title, description=HOST_TEXT, details=HOST_DETAILS, priority='medium',
            metadata={'files': ['seed.txt'], **metadata},
        ))

    async def file_rider(self, title: str, *, files: Sequence[str] | None = None, **metadata: Any) -> int:
        """A held low follow-up of one item, whose key is :func:`rider_item_key`."""
        declared = list(files) if files is not None else [_rider_file(title)]
        rider = await self.stack.file_normal(
            title=title, description=f'{title}: one observation.', priority='low',
            metadata={
                'source': 'agent-followup', 'spawn_context': 'agent_followup', 'spawned_from': _ORIGIN,
                'files': declared, FOLLOWUP_ITEMS_METADATA_KEY: [{'summary': title, 'files': declared}], **metadata,
            },
        )
        assert rider in await self.stack.held_ids(), rider
        return int(rider)

    async def carry(self, host: int, *riders: int) -> dict[str, Any]:
        """Accept every one of *riders* for *host* through the offer arm; the reply."""
        reply = await self.stack.call(
            'apply_rider_verdicts', host_id=host, mode='offer',
            offers=[{'rider_id': rider, 'rank': rank, 'verdict': 'accept'} for rank, rider in enumerate(riders, 1)],
        )
        assert [outcome['applied'] for outcome in reply['outcomes']] == ['carried'] * len(riders), reply
        return reply

    async def carried(self, *titles: str, host_title: str = 'Ship the retry budget') -> tuple[int, ...]:
        """A host and one rider per title, all carried: ``(host, *riders)``."""
        host = await self.file_host(host_title)
        riders = [await self.file_rider(title) for title in titles]
        await self.carry(host, *riders)
        return host, *riders

    async def stamp(self, host: int, rider: int, *, deliverable: bool = True) -> bool:
        """Stamp *rider* deliverable or not for *host*; whether the store took the stamp."""
        answer = await self.stack.interceptor.stamp_rider_deliverability(
            self.root, host_id=host, rider_id=rider, deliverable=deliverable,
        )
        assert (answer.host_id, answer.rider_id) == (host, rider), answer
        return answer.stamped

    async def release(self, host: int, rider: int, reason: RiderReleaseReason) -> RiderRelease:
        answer = await self.stack.interceptor.release_rider(self.root, host_id=host, rider_id=rider, reason=reason)
        assert (answer.host_id, answer.rider_id) == (host, rider), answer
        return answer

    async def assert_released(self, rider: int, reason: str, *, status: str = 'pending') -> None:
        """*rider* is back in the pool: held, carried by nobody, its last release *reason*."""
        row, metadata = await self.row(rider), await self.metadata(rider)
        assert row['status'] == status, row
        assert RIDER_OF_METADATA_KEY not in metadata, metadata
        assert await self.dependencies(rider) == {await self.holder()}, row
        assert metadata[FOLLOWUP_HOLD_METADATA_KEY].get('promoted') is None, metadata
        ledger = metadata[RIDER_LEDGER_METADATA_KEY]
        assert CARRY_STAMPS.isdisjoint(ledger), ledger
        assert ledger['last_release_reason'] == reason, ledger

    async def age_carry(self, rider: int, *, days: float) -> None:
        """Rewrite the carry's start to *days* ago, straight in the store."""
        ledger = await self.ledger(rider)
        carried_at = (datetime.now(UTC) - timedelta(days=days)).isoformat()
        await self.write_metadata(rider, {RIDER_LEDGER_METADATA_KEY: {**ledger, 'carried_at': carried_at}})

    async def write_metadata(self, task_id: int, metadata: Mapping[str, Any]) -> None:
        """Merge *metadata* straight into the store, past the interceptor's write-authority guards."""
        await self.stack.backend.update_task(
            str(task_id), self.root, metadata=dict(metadata), metadata_mode='merge',
        )

    async def corrupt_metadata(self, task_id: int, key: str, value: object) -> None:
        """Set one metadata key past the store's own schema floor too, as a row from another release may hold it."""
        await self._execute(
            'UPDATE tasks SET metadata = json_set(metadata, ?, json(?)) WHERE id = ?',
            (f'$.{key}', json.dumps(value), task_id),
        )

    def commit_on_main(self, name: str = 'landed.txt') -> str:
        """A new commit on ``main``; its full sha."""
        (Path(self.root) / name).write_text(f'{name}\n')
        git_stdout(self.root, 'add', name)
        git_stdout(self.root, 'commit', '-q', '-m', f'add {name}')
        return git_stdout(self.root, 'rev-parse', 'HEAD')

    async def set_status(self, task_id: int, status: str, **args: Any) -> dict[str, Any]:
        return await self.stack.call('set_task_status', id=str(task_id), status=status, **args)

    async def land(self, host: int, commit: str, *, kind: str = 'merged', **provenance: Any) -> dict[str, Any]:
        """Write *host* done citing *commit* under *kind*; the reply, which must be a success."""
        reply = await self.set_status(
            host, 'done', done_provenance={'kind': kind, 'commit': commit, **provenance},
        )
        assert 'error' not in reply, reply
        return reply

    async def row(self, task_id: int) -> dict[str, Any]:
        return await self.stack.row(str(task_id))

    async def metadata(self, task_id: int) -> dict[str, Any]:
        return await self.stack.metadata(str(task_id))

    async def ledger(self, rider: int) -> dict[str, Any]:
        return (await self.metadata(rider))[RIDER_LEDGER_METADATA_KEY]

    async def rider_of(self, rider: int) -> int | None:
        return (await self.metadata(rider)).get(RIDER_OF_METADATA_KEY)

    async def status(self, task_id: int) -> str:
        return (await self.row(task_id))['status']

    async def dependencies(self, task_id: int) -> set[int]:
        return {int(dependency) for dependency in await self.stack.dependencies(str(task_id))}

    async def holder(self) -> int:
        [holder] = await self.stack.holder_ids()
        return int(holder)

    async def promotion(self, rider: int) -> dict[str, Any] | None:
        """The rider's recorded promotion, ``by`` and ``ref`` only."""
        promoted = (await self.metadata(rider))[FOLLOWUP_HOLD_METADATA_KEY].get('promoted')
        return None if promoted is None else {'by': promoted['by'], 'ref': promoted['ref']}

    async def is_held(self, task_id: int) -> bool:
        return str(task_id) in await self.stack.held_ids()

    async def item_keys(self, task_id: int) -> list[str]:
        return [item['key'] for item in (await self.metadata(task_id)).get(FOLLOWUP_ITEMS_METADATA_KEY, [])]

    async def events(self, event_type: EventType) -> list[dict[str, Any]]:
        return await self.stack.events(event_type)

    def refusing(self, task_id: int, *, status: str | None = None) -> AbstractAsyncContextManager[None]:
        """While open, the store aborts every update of *task_id* (only one landing *status*, when given)."""
        return self._fault(task_id, status, "SELECT RAISE(ABORT, 'refused')")

    def losing(self, task_id: int, *, status: str | None = None) -> AbstractAsyncContextManager[None]:
        """While open, the store skips every such update without an error."""
        return self._fault(task_id, status, 'SELECT RAISE(IGNORE)')

    @contextmanager
    def unjournaled(self, task_id: int, event_type: EventType) -> Iterator[None]:
        """While open, journaling an event of *event_type* about *task_id* raises."""
        push = self.stack.event_buffer.push

        async def failing(event: ReconciliationEvent) -> None:
            if event.type is event_type and str(task_id) in {str(event.payload.get(key)) for key in ('rider', 'task_id')}:
                raise OSError('no space left on device')
            await push(event)

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(self.stack.event_buffer, 'push', failing)
            yield

    @asynccontextmanager
    async def _fault(self, task_id: int, status: str | None, body: str) -> AsyncIterator[None]:
        name = f'rider_fault_{next(self._faults)}'
        condition = f'NEW.id = {task_id}' + (f" AND NEW.status = '{status}'" if status else '')
        await self._execute(f'CREATE TRIGGER {name} BEFORE UPDATE ON tasks WHEN {condition} BEGIN {body}; END')
        try:
            yield
        finally:
            await self._execute(f'DROP TRIGGER {name}')

    async def _execute(self, sql: str, parameters: Sequence[object] = ()) -> None:
        async with aiosqlite.connect(tasks_db(self.root)) as conn:
            await conn.execute(sql, parameters)
            await conn.commit()


def _rider_file(title: str) -> str:
    return f'src/{title.lower().replace(" ", "_")}.py'


def rider_item_key(title: str, *, files: Sequence[str] | None = None) -> str:
    """The key of the one item :meth:`RiderWorld.file_rider` files for *title*."""
    declared = list(files) if files is not None else [_rider_file(title)]
    return item_key(origin_task=_ORIGIN, files=declared, summary=title)


@asynccontextmanager
async def rider_world(tmp_path: Path) -> AsyncIterator[RiderWorld]:
    root = tmp_path / 'proj'
    root.mkdir()
    _init_git_repo(root)
    async with built_stack(tmp_path) as stack:
        yield RiderWorld(stack)


@pytest_asyncio.fixture
async def world(tmp_path: Path) -> AsyncIterator[RiderWorld]:
    async with rider_world(tmp_path) as built:
        yield built


@pytest.fixture
def rider_guard() -> Iterator[None]:
    """The rider promotion guard registered, as a deployed server registers it at start."""
    register_promotion_guard(rider_promotion_guard)
    try:
        yield
    finally:
        unregister_promotion_guard(rider_promotion_guard)
