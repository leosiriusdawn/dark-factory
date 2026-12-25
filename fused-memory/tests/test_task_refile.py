"""The cross-project refile tools, driven through the real MCP tools (task 3124).

``refile_task_preview`` is read-only: it reports what ``refile_task`` would do — the
destination draft, the dependencies translated into the destination's spelling, the
re-point plan for every live dependent, the spawned-only children kept, and the
refusals — and writes nothing. ``refile_task`` performs it.

Every stack is a real SQLite store, interceptor and MCP server over two git checkouts
(``_fm_cancel_children_stack``): project A holds the misfiled source S, and project B
is the destination.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import (
    Project,
    ScriptedBackend,
    Stack,
    StackBuilder,
    StackFactory,
    StoreSnapshot,
    assert_nothing_written,
    scripted,
    store_snapshot,
)
from escalation.categories import EscalationCategory
from escalation.models import MOOT_TERMINAL_SUBJECT, Escalation
from escalation.queue import EscalationQueue
from shared.cancel_dispositions import REASON_MAX_CHARS
from shared.escalation_endpoint import ORCHESTRATOR_CONFIG_NAME
from shared.project_layout import escalation_queue_dir
from shared.task_deferral import UntilConditionDeferral, record_to_json
from shared.task_refile import CROSS_REPO_REFILE_OF_KEY, REFILED_AS_KEY
from shared.task_transitions import ActorClass

pytestmark = pytest.mark.medium

_REASON = 'the work lives in project B'
_NEW = '<new>'
"""The id placeholder the preview spells a not-yet-created destination with."""


@pytest_asyncio.fixture
async def build_stack(tmp_path: Path) -> AsyncIterator[StackBuilder]:
    """StackFactory.build; every stack built is closed at teardown."""
    factory = StackFactory(tmp_path)
    try:
        yield factory.build
    finally:
        await factory.close()


@dataclass(frozen=True)
class World:
    """Source S in project A and everything around it."""

    stack: Stack
    dest: Project
    source: str
    live_dep: str
    done_dep: str
    local_dependent: str
    dest_dependent: str
    spawned_child: str

    @property
    def a(self) -> Project:
        return self.stack.project


async def _seed_source(project: Project, **fields: Any) -> str:
    created = await project.backend.add_task(
        project_root=project.root,
        title='Misfiled work',
        description='Fix the thing that lives in project B.',
        details='Step one, then step two.',
        priority='high',
        metadata=json.dumps({'files': ['src/b_module.py'], 'cross_repo': True, **fields}),
        status='pending',
    )
    return str(created['id'])


async def _world(build_stack: StackBuilder, *, other_projects: int = 1, **build: Any) -> World:
    stack = await build_stack(
        other_projects=other_projects, register_roots=True, curator=False, **build,
    )
    dest = stack.others[0]
    live_dep = await stack.seed('pending', 'L')
    done_dep = await stack.seed('done', 'D')
    source = await _seed_source(stack.project)
    for depends_on in (live_dep, done_dep):
        await stack.backend.add_dependency(source, depends_on, stack.root)
    local_dependent = await stack.seed('pending', 'C1', dependencies=[source])
    dest_dependent = await dest.seed(
        'pending', 'C2', {'external_deps': [stack.ref(source)]},
    )
    spawned_child = await stack.seed('pending', 'C3', {'spawned_from': int(source)})
    return World(
        stack=stack,
        dest=dest,
        source=source,
        live_dep=live_dep,
        done_dep=done_dep,
        local_dependent=local_dependent,
        dest_dependent=dest_dependent,
        spawned_child=spawned_child,
    )


async def _preview(world: World, **args: Any) -> dict[str, Any]:
    return await world.stack.call(
        'refile_task_preview',
        **{
            'source_project_root': world.a.root,
            'source_task_id': int(world.source),
            'dest_project_root': world.dest.root,
            'reason': _REASON,
            **args,
        },
    )


async def _dest_snapshot(world: World) -> StoreSnapshot:
    tasks = (await world.dest.backend.get_tasks(world.dest.root))['tasks']
    return StoreSnapshot(
        statuses={str(task['id']): task['status'] for task in tasks},
        edges=await world.dest.backend.get_dependency_edges(world.dest.root),
        stamped=frozenset(
            str(task['id']) for task in tasks if CROSS_REPO_REFILE_OF_KEY in (task.get('metadata') or {})
        ),
    )


def _codes(reply: dict[str, Any]) -> list[str]:
    return [refusal['code'] for refusal in reply['refusals']]


# --- the preview -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_preview_reports_the_whole_refile_and_writes_nothing(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack)
    before_a, before_b = await store_snapshot(world.stack), await _dest_snapshot(world)

    reply = await _preview(world)

    assert reply['outcome'] == 'preview', reply
    assert reply['refusals'] == []
    assert reply['source']['ref'] == world.a.ref(world.source)
    assert reply['destination']['project_id'] == world.dest.project_id
    assert reply['destination']['task_id'] is None
    assert reply['destination']['draft'] == {
        'title': 'Misfiled work',
        'description': 'Fix the thing that lives in project B.',
        'details': 'Step one, then step two.',
        'priority': 'high',
        'metadata': {CROSS_REPO_REFILE_OF_KEY: world.a.ref(world.source)},
    }
    assert set(reply['dropped_metadata_keys']) >= {'files', 'cross_repo'}
    assert reply['dependencies'] == [world.a.ref(world.live_dep)]
    assert sorted(
        (row['project_id'], row['task_id'], row['add'], row['remove'])
        for row in reply['repoint']
    ) == sorted([
        (world.a.project_id, int(world.local_dependent),
         f'{world.dest.project_id}:{_NEW}', world.source),
        (world.dest.project_id, int(world.dest_dependent),
         _NEW, world.a.ref(world.source)),
    ])
    assert [row['task_id'] for row in reply['kept_children']] == [int(world.spawned_child)]
    await assert_nothing_written(world.stack, before_a, world.source)
    assert await _dest_snapshot(world) == before_b


async def _refused(world: World, code: str, **args: Any) -> None:
    before_a, before_b = await store_snapshot(world.stack), await _dest_snapshot(world)

    reply = await _preview(world, **args)

    assert code in _codes(reply), reply
    await assert_nothing_written(world.stack, before_a, world.source)
    assert await _dest_snapshot(world) == before_b


@pytest.mark.asyncio
async def test_a_destination_in_the_source_project_is_refused(build_stack: StackBuilder) -> None:
    world = await _world(build_stack)
    await _refused(world, 'same_project', dest_project_root=world.a.root)


@pytest.mark.asyncio
async def test_a_destination_outside_the_known_projects_is_refused(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack)
    stranger = await build_stack()
    await _refused(world, 'unknown_destination_project', dest_project_root=stranger.root)


@pytest.mark.asyncio
async def test_a_missing_source_is_refused(build_stack: StackBuilder) -> None:
    world = await _world(build_stack)
    await _refused(world, 'source_not_found', source_task_id=int(world.source) + 999)


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ['done', 'in-progress'])
async def test_a_source_that_is_done_or_running_is_refused(
    build_stack: StackBuilder, status: str,
) -> None:
    world = await _world(build_stack)
    await world.stack.backend.set_task_status(
        world.source, status, world.a.root, actor=ActorClass.HUMAN,
    )
    await _refused(world, 'source_status_not_refileable')


@pytest.mark.asyncio
async def test_a_deterministic_source_is_refused(build_stack: StackBuilder) -> None:
    world = await _world(build_stack)
    await world.stack.backend.update_task(
        world.source, world.a.root,
        metadata=json.dumps({'task_kind': 'deterministic'}), metadata_mode='merge',
    )
    await _refused(world, 'source_task_kind_not_normal')


@pytest.mark.asyncio
@pytest.mark.parametrize('reason', ['', '   ', 'x' * (REASON_MAX_CHARS + 1)])
async def test_an_empty_or_overlong_reason_is_refused(
    build_stack: StackBuilder, reason: str,
) -> None:
    world = await _world(build_stack)
    await _refused(world, 'reason_invalid', reason=reason)


# --- the source's escalations ------------------------------------------------------


def _queue(project: Project) -> EscalationQueue:
    return EscalationQueue(escalation_queue_dir(project.root))


def _file(project: Project, task_id: str, *, level: int, summary: str) -> Escalation:
    queue = _queue(project)
    record = Escalation(
        id=queue.make_id(task_id), task_id=task_id, agent_role='implementer',
        severity='blocking', category=EscalationCategory.SCOPE_VIOLATION,
        summary=summary, level=level,
    )
    queue.submit(record)
    return record


def _seed_escalations(world: World) -> list[Escalation]:
    """S's two pending records in A, a resolved one, and B's record for the same id."""
    pending = [
        _file(world.a, world.source, level=0, summary='the files live in project B'),
        _file(world.a, world.source, level=1, summary='promoted: still misfiled'),
    ]
    resolved = Escalation(
        id=_queue(world.a).make_id(world.source), task_id=world.source, agent_role='implementer',
        severity='blocking', category=EscalationCategory.SCOPE_VIOLATION, summary='old',
    )
    _queue(world.a).submit_resolved(
        resolved, 'answered', resolved_by='interactive', resolution_class='addressed',
    )
    _file(world.dest, world.source, level=0, summary="project B's own task with S's id")
    return pending


def _write_escalation_port(project: Project, port: int) -> None:
    (Path(project.root) / ORCHESTRATOR_CONFIG_NAME).write_text(f'escalation:\n  port: {port}\n')


@pytest.mark.asyncio
async def test_the_preview_lists_only_the_sources_pending_escalations_with_their_close(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack)
    pending = _seed_escalations(world)
    _write_escalation_port(world.a, 18123)

    reply = await _preview(world)

    listed = sorted(reply['open_escalations'], key=lambda row: row['id'])
    assert [
        (row['id'], row['level'], row['category'], row['summary']) for row in listed
    ] == sorted(
        (record.id, record.level, EscalationCategory.SCOPE_VIOLATION.value, record.summary)
        for record in pending
    )
    for row in listed:
        close = dict(row['close'])
        assert f'{world.dest.project_id}:{_NEW}' in close.pop('resolution')
        assert close == {
            'escalation_id': row['id'],
            'action': 'close_only',
            'resolution_class': MOOT_TERMINAL_SUBJECT,
            'project_root': world.a.root,
        }
    assert reply['escalation_server'] == {
        'project_root': world.a.root, 'url': 'http://127.0.0.1:18123/mcp',
    }
    assert 'escalation_endpoint_unknown' not in _codes({'refusals': reply['warnings']})


@pytest.mark.asyncio
async def test_a_source_without_an_escalation_endpoint_is_warned_about(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack)
    _seed_escalations(world)

    reply = await _preview(world)

    assert len(reply['open_escalations']) == 2
    assert reply['escalation_server'] == {'project_root': world.a.root, 'url': None}
    assert 'escalation_endpoint_unknown' in _codes({'refusals': reply['warnings']})


# --- the refile --------------------------------------------------------------------


async def _refile(world: World, **args: Any) -> dict[str, Any]:
    return await world.stack.call(
        'refile_task',
        **{
            'source_project_root': world.a.root,
            'source_task_id': int(world.source),
            'dest_project_root': world.dest.root,
            'reason': _REASON,
            **args,
        },
    )


def _external_deps(task: dict[str, Any]) -> list[str]:
    return list((task.get('metadata') or {}).get('external_deps') or [])


def _ids(values: Any) -> set[str]:
    return {str(value) for value in values or ()}


@pytest.mark.asyncio
async def test_a_refile_moves_the_task_and_its_dependents_and_cancels_the_source(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    source_ref = world.a.ref(world.source)

    reply = await _refile(world)

    assert reply['outcome'] == 'complete', reply
    assert reply['success'] is True
    assert reply['dest_project_id'] == world.dest.project_id
    new_id = str(reply['dest_task_id'])
    new_ref = world.dest.ref(new_id)

    created = await world.stack.read(new_id, world.dest.root)
    assert created['status'] == 'pending'
    metadata = created['metadata']
    assert metadata[CROSS_REPO_REFILE_OF_KEY] == source_ref
    assert not {'files', 'cross_repo', 'filed_from_project'} & set(metadata)
    assert (created['title'], created['description'], created['details']) == (
        'Misfiled work', 'Fix the thing that lives in project B.', 'Step one, then step two.',
    )
    assert world.a.ref(world.live_dep) in _external_deps(created)
    assert await world.stack.ticket_store.list_tickets(world.dest.project_id) == []

    local_dependent = await world.stack.read(world.local_dependent)
    assert new_ref in _external_deps(local_dependent)
    assert world.source not in _ids(local_dependent.get('dependencies'))
    dest_dependent = await world.stack.read(world.dest_dependent, world.dest.root)
    assert new_id in _ids(dest_dependent.get('dependencies'))
    assert source_ref not in _external_deps(dest_dependent)

    source = await world.stack.read(world.source)
    assert source['status'] == 'cancelled'
    assert source['metadata'][REFILED_AS_KEY] == new_ref
    assert source['metadata']['cancel_reason']['kind'] == 'refiled'
    assert source['metadata']['cancel_reason']['note'] == _REASON
    kept = (await world.stack.read(world.spawned_child))['metadata']['cancel_dispositions']
    assert [(entry['parent'], entry['action']) for entry in kept] == [(source_ref, 'keep')]

    assert sorted((row['project_id'], row['task_id']) for row in reply['repointed']) == sorted([
        (world.a.project_id, int(world.local_dependent)),
        (world.dest.project_id, int(world.dest_dependent)),
    ])
    assert reply['open_escalations'] == []


@pytest.mark.asyncio
async def test_a_refile_is_not_complete_until_the_sources_escalations_are_closed(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    first, second = _file(world.a, world.source, level=0, summary='misfiled'), _file(
        world.a, world.source, level=1, summary='promoted: still misfiled',
    )

    awaiting = await _refile(world)

    assert awaiting['outcome'] == 'awaiting_escalation_closure', awaiting
    assert 'success' not in awaiting
    assert sorted(row['id'] for row in awaiting['open_escalations']) == sorted([first.id, second.id])
    for row in awaiting['open_escalations']:
        assert row['close']['escalation_id'] == row['id']
        assert row['close']['project_root'] == world.a.root
    new_id = awaiting['dest_task_id']
    assert (await world.stack.read(world.source))['status'] == 'cancelled'
    assert (await world.stack.read(new_id, world.dest.root))['status'] == 'pending'

    _queue(world.a).resolve(
        first.id, 'refiled', resolved_by='tester', resolution_class=MOOT_TERMINAL_SUBJECT,
    )
    still = await _refile(world)

    assert still['outcome'] == 'awaiting_escalation_closure', still
    assert [row['id'] for row in still['open_escalations']] == [second.id]
    assert still['dest_task_id'] == new_id

    _queue(world.a).resolve(
        second.id, 'refiled', resolved_by='tester', resolution_class=MOOT_TERMINAL_SUBJECT,
    )
    done = await _refile(world)

    assert done['outcome'] == 'complete', done
    assert done['success'] is True
    assert done['dest_task_id'] == new_id
    marked = await world.stack.interceptor.find_tasks_by_metadata(
        world.dest.root, CROSS_REPO_REFILE_OF_KEY, world.a.ref(world.source),
    )
    assert [row['task_id'] for row in marked['results']] == [int(new_id)]


# --- forward recovery and concurrency -----------------------------------------------


async def _scripted_world(build_stack: StackBuilder) -> tuple[World, ScriptedBackend]:
    world = await _world(build_stack, reason_enforce=True, backend_factory=ScriptedBackend)
    return world, scripted(world.stack)


async def _marker_rows(world: World) -> list[int]:
    found = await world.stack.interceptor.find_tasks_by_metadata(
        world.dest.root, CROSS_REPO_REFILE_OF_KEY, world.a.ref(world.source),
    )
    return [row['task_id'] for row in found['results']]


@pytest.mark.asyncio
async def test_a_refile_whose_cancel_failed_is_reported_in_progress_and_resumes(
    build_stack: StackBuilder,
) -> None:
    world, backend = await _scripted_world(build_stack)
    backend.lose_next_status.add((world.a.root, 'cancelled'))

    failed = await _refile(world)

    assert failed['outcome'] == 'failed', failed
    assert failed['step'] == 'cancel_source'
    new_id = failed['dest_task_id']
    assert new_id is not None
    assert 'commit_destination' in failed['landed']
    assert (await world.stack.read(world.source))['status'] == 'pending'
    assert await _marker_rows(world) == [new_id]

    preview = await _preview(world)

    assert preview['refile_in_progress'] == {'task_id': new_id, 'status': 'pending'}, preview

    resumed = await _refile(world)

    assert resumed['outcome'] == 'complete', resumed
    assert resumed['dest_task_id'] == new_id
    assert (await world.stack.read(world.source))['status'] == 'cancelled'
    assert await _marker_rows(world) == [new_id]


@pytest.mark.asyncio
async def test_a_refile_whose_destination_commit_failed_writes_no_source_row_and_resumes(
    build_stack: StackBuilder,
) -> None:
    world, backend = await _scripted_world(build_stack)
    before_a = await store_snapshot(world.stack)
    dest_dependent = await world.stack.read(world.dest_dependent, world.dest.root)
    backend.lose_next_status.add((world.dest.root, 'pending'))

    failed = await _refile(world)

    assert failed['outcome'] == 'failed', failed
    assert failed['step'] == 'commit_destination'
    assert await store_snapshot(world.stack) == before_a
    source = await world.stack.read(world.source)
    assert REFILED_AS_KEY not in (source.get('metadata') or {})
    assert await world.stack.read(world.dest_dependent, world.dest.root) == dest_dependent

    resumed = await _refile(world)

    assert resumed['outcome'] == 'complete', resumed
    assert resumed['dest_task_id'] == failed['dest_task_id']
    assert (await world.stack.read(resumed['dest_task_id'], world.dest.root))['status'] == 'pending'
    assert await _marker_rows(world) == [resumed['dest_task_id']]


@pytest.mark.asyncio
async def test_concurrent_refiles_of_one_source_create_one_destination(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True)

    replies = await asyncio.gather(_refile(world), _refile(world))

    assert [reply['outcome'] for reply in replies] == ['complete', 'complete'], replies
    assert replies[0]['dest_task_id'] == replies[1]['dest_task_id']
    assert await _marker_rows(world) == [replies[0]['dest_task_id']]


# --- adopting an existing destination ----------------------------------------------


async def _dest_ids(world: World) -> set[str]:
    return {str(task['id']) for task in (await world.dest.backend.get_tasks(world.dest.root))['tasks']}


@pytest.mark.asyncio
async def test_the_preview_of_an_adoption_plans_the_repoint_onto_the_existing_task(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack)
    existing = await world.dest.seed('pending', 'E')
    before_a, before_b = await store_snapshot(world.stack), await _dest_snapshot(world)

    reply = await _preview(world, dest_task_id=int(existing))

    assert reply['outcome'] == 'preview', reply
    assert reply['destination']['task_id'] == int(existing)
    assert sorted((row['task_id'], row['add']) for row in reply['repoint']) == sorted([
        (int(world.local_dependent), world.dest.ref(existing)),
        (int(world.dest_dependent), existing),
    ])
    await assert_nothing_written(world.stack, before_a, world.source)
    assert await _dest_snapshot(world) == before_b


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ['pending', 'done'])
async def test_a_refile_adopts_an_existing_destination(
    build_stack: StackBuilder, status: str,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    existing = await world.dest.seed(status, 'E')
    dest_ids = await _dest_ids(world)

    reply = await _refile(world, dest_task_id=int(existing))

    assert reply['outcome'] == 'complete', reply
    assert str(reply['dest_task_id']) == existing
    assert await _dest_ids(world) == dest_ids
    adopted = await world.stack.read(existing, world.dest.root)
    assert adopted['status'] == status
    assert adopted['metadata'][CROSS_REPO_REFILE_OF_KEY] == world.a.ref(world.source)
    assert world.dest.ref(existing) in _external_deps(await world.stack.read(world.local_dependent))
    assert existing in _ids(
        (await world.stack.read(world.dest_dependent, world.dest.root)).get('dependencies'),
    )
    source = await world.stack.read(world.source)
    assert source['status'] == 'cancelled'
    assert source['metadata'][REFILED_AS_KEY] == world.dest.ref(existing)


async def _adoption_refused(world: World, dest_task_id: int, code: str) -> None:
    before_a, before_b = await store_snapshot(world.stack), await _dest_snapshot(world)

    for reply in (
        await _preview(world, dest_task_id=dest_task_id),
        await _refile(world, dest_task_id=dest_task_id),
    ):
        assert reply['outcome'] == 'refused', reply
        assert code in _codes(reply), reply
    await assert_nothing_written(world.stack, before_a, world.source)
    assert await _dest_snapshot(world) == before_b


@pytest.mark.asyncio
async def test_adopting_a_missing_destination_is_refused(build_stack: StackBuilder) -> None:
    world = await _world(build_stack, reason_enforce=True)
    await _adoption_refused(world, 9999, 'dest_task_not_found')


@pytest.mark.asyncio
async def test_adopting_a_cancelled_destination_is_refused(build_stack: StackBuilder) -> None:
    world = await _world(build_stack, reason_enforce=True)
    cancelled = await world.dest.seed('cancelled', 'E')
    await _adoption_refused(world, int(cancelled), 'dest_task_cancelled')


@pytest.mark.asyncio
async def test_adopting_beside_another_destination_of_the_source_is_refused(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    await world.dest.seed('pending', 'N', {CROSS_REPO_REFILE_OF_KEY: world.a.ref(world.source)})
    existing = await world.dest.seed('pending', 'E')
    await _adoption_refused(world, int(existing), 'dest_marker_conflict')


@pytest.mark.asyncio
async def test_adopting_a_task_already_refiled_from_another_source_is_refused(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    existing = await world.dest.seed(
        'pending', 'E', {CROSS_REPO_REFILE_OF_KEY: world.a.ref(world.live_dep)},
    )
    await _adoption_refused(world, int(existing), 'dest_refile_of_another_source')


# --- the dependents and children around the source ---------------------------------


@pytest.mark.asyncio
async def test_a_dependent_in_a_project_the_server_cannot_write_is_refused(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True, other_projects=2)
    third = world.stack.others[1]
    await third.seed('pending', 'C4', {'external_deps': [world.a.ref(world.source)]})
    assert world.stack.known_projects is not None
    del world.stack.known_projects[third.project_id]
    before_a, before_b = await store_snapshot(world.stack), await _dest_snapshot(world)

    for reply in (await _preview(world), await _refile(world)):
        assert reply['outcome'] == 'refused', reply
        assert 'dependent_project_unknown' in _codes(reply), reply
    await assert_nothing_written(world.stack, before_a, world.source)
    assert await _dest_snapshot(world) == before_b


@pytest.mark.asyncio
async def test_a_dependent_that_gains_its_edge_after_the_repoint_is_moved_by_a_rerun(
    build_stack: StackBuilder,
) -> None:
    world, backend = await _scripted_world(build_stack)
    late = await world.stack.seed('pending', 'C5')
    backend.after_update[world.source] = lambda: backend.add_dependency(
        late, world.source, world.a.root,
    )

    failed = await _refile(world)

    assert failed['outcome'] == 'failed', failed
    assert failed['step'] == 'repoint_dependents'
    assert 'cancel_source' not in failed['landed']
    assert (await world.stack.read(world.source))['status'] == 'pending'
    assert world.source in _ids((await world.stack.read(late)).get('dependencies'))

    resumed = await _refile(world)

    assert resumed['outcome'] == 'complete', resumed
    assert resumed['dest_task_id'] == failed['dest_task_id']
    moved = await world.stack.read(late)
    assert world.source not in _ids(moved.get('dependencies'))
    assert world.dest.ref(resumed['dest_task_id']) in _external_deps(moved)
    assert 'cancel_dispositions' not in (moved.get('metadata') or {})


@pytest.mark.asyncio
async def test_a_child_spawned_from_and_depending_on_the_source_is_repointed_then_kept(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    both = await world.stack.seed(
        'pending', 'C6', {'spawned_from': int(world.source)}, dependencies=[world.source],
    )

    preview = await _preview(world)

    assert ('both', int(both)) in {(row['relation'], row['task_id']) for row in preview['repoint']}
    assert int(both) in {row['task_id'] for row in preview['kept_children']}

    reply = await _refile(world)

    assert reply['outcome'] == 'complete', reply
    child = await world.stack.read(both)
    assert world.source not in _ids(child.get('dependencies'))
    assert world.dest.ref(reply['dest_task_id']) in _external_deps(child)
    assert [entry['action'] for entry in child['metadata']['cancel_dispositions']] == ['keep']


@pytest.mark.asyncio
async def test_a_blocked_dependent_is_listed_for_repending(build_stack: StackBuilder) -> None:
    world = await _world(build_stack, reason_enforce=True)
    await world.stack.backend.set_task_status(
        world.local_dependent, 'blocked', world.a.root, actor=ActorClass.HUMAN,
    )

    reply = await _refile(world)

    assert reply['outcome'] == 'complete', reply
    assert [
        (row['project_id'], row['task_id']) for row in reply['repend_required']
    ] == [(world.a.project_id, int(world.local_dependent))]


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ['blocked', 'deferred'])
async def test_a_blocked_or_deferred_source_is_refiled(
    build_stack: StackBuilder, status: str,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    await world.stack.backend.set_task_status(
        world.source, status, world.a.root, actor=ActorClass.HUMAN,
    )

    reply = await _refile(world)

    assert reply['outcome'] == 'complete', reply
    assert (await world.stack.read(world.source))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_a_destination_the_path_guard_stamps_is_warned_about(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    await world.stack.backend.update_task(
        world.source, world.a.root, description='Fix the deadlock in orchestrator/harness.py.',
    )

    reply = await _refile(world)

    assert reply['outcome'] == 'complete', reply
    created = await world.stack.read(reply['dest_task_id'], world.dest.root)
    assert 'possible_scope_mismatch' in created['metadata']
    assert 'possible_scope_mismatch' in _codes({'refusals': reply['warnings']})


@pytest.mark.asyncio
async def test_a_destination_deferred_under_another_hold_is_left_deferred(
    build_stack: StackBuilder,
) -> None:
    world = await _world(build_stack, reason_enforce=True)
    now = datetime(2026, 12, 25, tzinfo=UTC)
    hold = record_to_json(UntilConditionDeferral(
        condition='the operator says go', deferred_at=now, stamped_at=now,
    ))
    held = await world.dest.seed(
        'deferred', 'N', {CROSS_REPO_REFILE_OF_KEY: world.a.ref(world.source), 'deferral': hold},
    )

    reply = await _refile(world)

    assert reply['outcome'] == 'complete', reply
    assert str(reply['dest_task_id']) == held
    assert 'destination_held' in _codes({'refusals': reply['warnings']})
    destination = await world.stack.read(held, world.dest.root)
    assert destination['status'] == 'deferred'
    assert world.a.ref(world.live_dep) not in _external_deps(destination)
    assert (await world.stack.read(world.source))['status'] == 'cancelled'
