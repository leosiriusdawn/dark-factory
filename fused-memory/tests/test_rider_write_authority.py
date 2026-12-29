"""``metadata.rider_of`` and ``metadata.rider_ledger`` are refused from any caller (plans/followup-riders-prd.md §4.6 row 18).

Each row drives the public MCP tools against a real SQLite store, ticket store and interceptor.
Their one writer, ``rider_carry.py``, writes through the backend, below these guards. So does the
curator's combine, which therefore refuses a carried rider as its target.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from _curator_helpers import combine_audit_records
from _rider_carry_fixtures import RiderWorld
from _rider_carry_fixtures import world as world
from _submit_stack import CuratorScript, Stack
from _submit_stack import curator_creates as curator_creates
from _submit_stack import curator_script as curator_script
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from _submit_stack import stack as stack

from fused_memory.middleware.curator_types import CuratorDecision, RewrittenTask

pytestmark = pytest.mark.medium

_HOST = 4242
_STORED: dict[str, Any] = {'files': ['pkg/a.py'], 'rider_of': _HOST, 'rider_ledger': {'offers': 2, 'declines': 1}}
_MODES = ['merge', 'additive', 'replace']


def _assert_refused(result: Any, task_id: str | None, *keys: str) -> None:
    assert result['success'] is False, result
    assert result['error'] == 'rider_write_authority', result
    assert result['error_type'] == 'RiderWriteAuthorityError', result
    assert result['task_id'] == task_id, result
    assert result['paths'] == [f'metadata.{key}' for key in keys], result
    assert 'apply_rider_verdicts' in result['hint'], result


@pytest.mark.asyncio
@pytest.mark.parametrize('planning_mode', [False, True])
@pytest.mark.parametrize('as_json', [False, True], ids=['object', 'json-string'])
@pytest.mark.parametrize(
    ('supplied', 'keys'),
    [
        ({'rider_of': _HOST}, ('rider_of',)),
        ({'rider_ledger': {'offers': 1}}, ('rider_ledger',)),
        ({'rider_ledger': {'offers': 1}, 'rider_of': _HOST}, ('rider_of', 'rider_ledger')),
    ],
    ids=['rider_of', 'rider_ledger', 'both'],
)
async def test_submit_task_refuses_a_caller_rider_key(
    stack: Stack, planning_mode: bool, as_json: bool, supplied: dict[str, Any], keys: tuple[str, ...],
) -> None:
    metadata = {'files': ['pkg/a.py'], **supplied}
    before = await stack.task_count()

    result = await stack.call(
        'submit_task', title='row 18 forged rider', description='forged rider metadata',
        planning_mode=planning_mode, metadata=json.dumps(metadata) if as_json else metadata,
    )

    _assert_refused(result, None, *keys)
    assert 'ticket' not in result
    assert await stack.task_count() == before


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', _MODES)
@pytest.mark.parametrize(
    ('supplied', 'keys'),
    [({'rider_of': _HOST}, ('rider_of',)), ({'rider_ledger': {'offers': 1}}, ('rider_ledger',))],
    ids=['rider_of', 'rider_ledger'],
)
async def test_update_task_cannot_add_a_rider_key(
    stack: Stack, mode: str, supplied: dict[str, Any], keys: tuple[str, ...],
) -> None:
    task_id = await stack.seed('never offered', {'files': ['pkg/a.py']})
    before = await stack.row(task_id)

    result = await stack.call(
        'update_task', id=task_id, metadata={'files': ['pkg/a.py'], **supplied}, metadata_mode=mode,
    )

    _assert_refused(result, task_id, *keys)
    assert await stack.row(task_id) == before


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', _MODES)
@pytest.mark.parametrize(
    ('altered', 'keys'),
    [({'rider_of': 99}, ('rider_of',)), ({'rider_ledger': {'offers': 2, 'declines': 0}}, ('rider_ledger',))],
    ids=['rider_of', 'rider_ledger'],
)
async def test_update_task_cannot_alter_a_rider_key(
    stack: Stack, mode: str, altered: dict[str, Any], keys: tuple[str, ...],
) -> None:
    task_id = await stack.seed('carried', _STORED)
    before = await stack.row(task_id)

    result = await stack.call(
        'update_task', id=task_id, metadata={**_STORED, **altered}, metadata_mode=mode,
    )

    _assert_refused(result, task_id, *keys)
    assert await stack.row(task_id) == before


@pytest.mark.asyncio
@pytest.mark.parametrize('omitted', ['rider_of', 'rider_ledger'])
async def test_a_replace_that_omits_a_stored_rider_key_is_refused(stack: Stack, omitted: str) -> None:
    task_id = await stack.seed('carried', _STORED)
    before = await stack.row(task_id)
    without = {key: value for key, value in _STORED.items() if key != omitted}

    result = await stack.call('update_task', id=task_id, metadata=without, metadata_mode='replace')

    _assert_refused(result, task_id, omitted)
    assert await stack.row(task_id) == before


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', _MODES)
async def test_an_unchanged_echo_is_accepted(stack: Stack, mode: str) -> None:
    task_id = await stack.seed('carried', _STORED)

    result = await stack.call(
        'update_task', id=task_id, metadata={**_STORED, 'x_note': 'echoed'}, metadata_mode=mode,
    )

    assert result.get('error') is None, result
    after = await stack.metadata(task_id)
    assert after['x_note'] == 'echoed'
    assert (after['rider_of'], after['rider_ledger']) == (_HOST, _STORED['rider_ledger'])


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['merge', 'additive'])
async def test_an_update_naming_neither_key_is_accepted(stack: Stack, mode: str) -> None:
    task_id = await stack.seed('carried', _STORED)

    result = await stack.call('update_task', id=task_id, metadata={'x_note': 'silent'}, metadata_mode=mode)

    assert result.get('error') is None, result
    after = await stack.metadata(task_id)
    assert after['x_note'] == 'silent'
    assert (after['rider_of'], after['rider_ledger']) == (_HOST, _STORED['rider_ledger'])


@pytest.mark.asyncio
async def test_a_combine_aimed_at_a_carried_rider_creates_its_candidate_instead(
    world: RiderWorld, curator_script: CuratorScript,
) -> None:
    _, rider = await world.carried('Tidy a')
    before = await world.row(rider)
    curator_script.decisions.append(CuratorDecision(
        action='combine', target_id=str(rider), target_fingerprint='Tidy a', justification='the same helper',
        rewritten_task=RewrittenTask(
            title='Tidy a and b', description='Both.', details='- a\n- b', files=['src/tidy_a.py'], priority='low',
        ),
    ))

    created = await world.file_rider('Tidy b')

    assert created != rider
    assert (await world.row(created))['title'] == 'Tidy b'
    assert await world.row(rider) == before
    [audit] = combine_audit_records()
    assert audit['refused_reason'] == 'target_is_carried'


@pytest.mark.asyncio
async def test_a_combine_target_with_no_metadata_is_no_rider(world: RiderWorld, curator_script: CuratorScript) -> None:
    created = await world.stack.backend.add_task(project_root=world.root, title='Bare')
    target = str(created['id'])
    curator_script.decisions.append(CuratorDecision(
        action='combine', target_id=target, target_fingerprint='Bare', justification='the same helper',
        rewritten_task=RewrittenTask(
            title='Bare and b', description='Both.', details='- a\n- b', files=['src/bare.py'], priority='low',
        ),
    ))

    _, resolved = await world.stack.submit(
        title='Tidy b', description='One observation.', priority='medium', metadata={'files': ['src/bare.py']},
    )

    assert (resolved['status'], resolved['task_id']) == ('combined', target)
