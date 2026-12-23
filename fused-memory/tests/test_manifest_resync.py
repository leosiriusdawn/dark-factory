"""Tests for fused_memory.server.manifest_resync — the capability-manifest re-sync.

decide_resync is the pure three-way rule (base = metadata.delivered_checks_stamp,
ours = metadata.delivered_checks, theirs = the sidecar at main), tested as one
table, one row per case (task 5489). The MCP tool resync_capability_manifests
is then driven end to end through the hermetic task stack against a real repo
on main, with the PRD-family arrange of _manifest_resync_fixtures.py.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _fm_git_repos import _init_git_repo, git_stdout
from _hermetic_task_stack import hermetic_task_stack
from _manifest_resync_fixtures import (
    FIRST,
    SECOND,
    THIRD,
    VACUOUS_PATTERN,
    check_names,
    commit_all,
    sidecar_rel,
    stamped_producer,
    task_metadata,
    write_prd_family,
)
from shared.capability_manifest import checks_digest
from shared.delivered_check import DeliveredCheckMeta, DeliveredChecksStamp

from fused_memory.reconciliation import cli_stage_runner
from fused_memory.server.manifest_resync import (
    EntryReport,
    ResyncKind,
    SidecarReport,
    SkipReason,
    decide_resync,
)

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SIDECAR = 'plans/x-prd.capability-manifest.yaml'
LABEL = 'alpha'

A = {'name': 'cap-a', 'kind': 'grep', 'pattern': 'FutureA', 'expect': 'present'}
B = {'name': 'cap-b', 'kind': 'grep', 'pattern': 'FutureB', 'expect': 'present'}
B2 = {**B, 'pattern': 'FutureB2'}
C = {'name': 'cap-c', 'kind': 'path', 'expect': 'present', 'paths': ['src/c.py']}


def _full(entry):
    return DeliveredCheckMeta.model_validate(entry).model_dump()


def _stamp(sidecar_entries, copied_entries=None, *, sidecar=SIDECAR, label=LABEL):
    return DeliveredChecksStamp(
        sidecar=sidecar,
        label=label,
        sidecar_digest=checks_digest(sidecar_entries),
        copied_digest=checks_digest(sidecar_entries if copied_entries is None else copied_entries),
        main_at_stamp='a' * 40,
    )


_IN_SYNC = {'kind': ResyncKind.IN_SYNC, 'refresh_stamp': False}

# (stamp, sidecar_entries at main, metadata_entries, base_entries, expected attributes).
# Name-list attributes are compared as lists; 'target' as the list of target names.
_TABLE = [
    pytest.param(
        _stamp([A, B]), [A, B], [A, B], [A, B], _IN_SYNC,
        id='1-stamped-nothing-moved-in-sync',
    ),
    pytest.param(
        _stamp([A, B]), [A, B], [A, B2], [A, B],
        {'kind': ResyncKind.METADATA_AHEAD, 'refresh_stamp': False},
        id='2-stamped-metadata-moved-metadata-ahead',
    ),
    pytest.param(
        _stamp([A]), [A, B], [A], [A],
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a', 'cap-b'], 'to_screen': ['cap-b'],
         'added': ['cap-b'], 'removed': [], 'changed': []},
        id='3-stamped-capability-appended-fast-forward',
    ),
    pytest.param(
        _stamp([A, B, C]), [A, B2], [A, B, C], [A, B, C],
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a', 'cap-b'], 'to_screen': ['cap-b'],
         'added': [], 'removed': ['cap-c'], 'changed': ['cap-b']},
        id='4-stamped-descriptor-edited-and-one-dropped-fast-forward',
    ),
    pytest.param(
        _stamp([A, B]), [], [A, B], [A, B],
        {'kind': ResyncKind.FAST_FORWARD, 'target': [], 'to_screen': [], 'added': [],
         'removed': ['cap-a', 'cap-b'], 'changed': []},
        id='5-stamped-mechanical-list-emptied-fast-forward',
    ),
    pytest.param(
        _stamp([A]), [A, B], [B, A], [A],
        {'kind': ResyncKind.IN_SYNC, 'refresh_stamp': True, 'to_screen': []},
        id='6-stamped-both-moved-and-agree-in-sync-refresh',
    ),
    pytest.param(
        _stamp([A]), [A, B], [A, C], [A],
        {'kind': ResyncKind.DIVERGED, 'refresh_stamp': False},
        id='7-stamped-both-moved-and-differ-diverged',
    ),
    pytest.param(None, [A, B], [B, A], None, _IN_SYNC, id='8-legacy-equal-in-sync-no-write'),
    pytest.param(
        None, [A, B, C], [A], None,
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a', 'cap-b', 'cap-c'],
         'to_screen': ['cap-b', 'cap-c'], 'added': ['cap-b', 'cap-c'], 'removed': [], 'changed': []},
        id='9-legacy-metadata-contained-additive-fast-forward',
    ),
    pytest.param(
        None, [A, B], [], None,
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a', 'cap-b'],
         'to_screen': ['cap-a', 'cap-b'], 'added': ['cap-a', 'cap-b']},
        id='9b-legacy-wiped-metadata-additive-fast-forward',
    ),
    pytest.param(
        None, [A], [A, B], None, {'kind': ResyncKind.DIVERGED},
        id='10-legacy-metadata-names-a-capability-the-sidecar-lacks-diverged',
    ),
    pytest.param(
        None, [A, B], [A, B2], None, {'kind': ResyncKind.DIVERGED},
        id='11-legacy-shared-descriptor-differs-diverged',
    ),
    pytest.param(
        _stamp([A, B], label='beta'), [A], [A, B], [A, B], {'kind': ResyncKind.DIVERGED},
        id='12-stamp-for-another-label-is-disregarded',
    ),
    pytest.param(
        _stamp([A, B], sidecar='plans/y-prd.capability-manifest.yaml'), [A], [A, B], [A, B],
        {'kind': ResyncKind.DIVERGED},
        id='12b-stamp-for-another-sidecar-is-disregarded',
    ),
    pytest.param(None, [_full(A)], [A], None, _IN_SYNC, id='13-sparse-metadata-equals-full-twin'),
    pytest.param(
        _stamp([_full(A)]), [_full(A)], [A], [_full(A)], _IN_SYNC,
        id='13b-stamped-sparse-metadata-equals-full-twin',
    ),
    pytest.param(
        _stamp([A, B]), [A], [A, B], [A],
        {'kind': ResyncKind.AWAITING_LANDING, 'refresh_stamp': False},
        id='14-main-lags-a-worktree-stamp-awaiting-landing',
    ),
    pytest.param(
        _stamp([A, B]), [A], [A, B], None,
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a'], 'removed': ['cap-b']},
        id='15-block-absent-at-main-at-stamp-so-main-moved',
    ),
]


@pytest.mark.parametrize(('stamp', 'sidecar_entries', 'metadata_entries', 'base_entries', 'expected'), _TABLE)
def test_decide_resync(stamp, sidecar_entries, metadata_entries, base_entries, expected):
    decision = decide_resync(
        sidecar=SIDECAR,
        label=LABEL,
        sidecar_entries=sidecar_entries,
        metadata_entries=metadata_entries,
        stamp=stamp,
        base_entries=base_entries,
    )
    actual = {}
    for attr in expected:
        value = getattr(decision, attr)
        if attr == 'target':
            value = [entry['name'] for entry in value]
        elif attr in {'to_screen', 'added', 'removed', 'changed'}:
            value = list(value)
        actual[attr] = value
    assert actual == expected


def test_a_fast_forward_target_keeps_sidecar_order_and_full_entries():
    decision = decide_resync(
        sidecar=SIDECAR, label=LABEL, sidecar_entries=[C, A], metadata_entries=[A],
        stamp=None, base_entries=None,
    )
    assert decision.kind is ResyncKind.FAST_FORWARD
    assert list(decision.target) == [_full(C), _full(A)]


def test_kinds_are_their_report_strings():
    assert [kind.value for kind in ResyncKind] == [
        'in_sync', 'fast_forward', 'metadata_ahead', 'awaiting_landing', 'diverged',
    ]


def test_skip_reasons_are_their_report_strings():
    assert [reason.value for reason in SkipReason] == [
        'multiply_bound', 'task_not_found', 'binding_mismatch', 'terminal',
    ]


def _entry(**fields):
    return EntryReport(sidecar=SIDECAR, label=LABEL, task_id='7', **fields)


@pytest.mark.parametrize(('report', 'clean'), [
    pytest.param(SidecarReport(path=SIDECAR), True, id='no-entries'),
    pytest.param(SidecarReport(path=SIDECAR, entries=(_entry(kind=ResyncKind.DIVERGED),)), True,
                 id='reported-only'),
    pytest.param(SidecarReport(path=SIDECAR, entries=(_entry(skipped=SkipReason.TERMINAL),)), True,
                 id='skipped'),
    pytest.param(SidecarReport(path=SIDECAR, entries=(_entry(), _entry(errors=('rejected',)))), False,
                 id='one-entry-errored'),
    pytest.param(SidecarReport(path=SIDECAR, errors=('failed to load',)), False, id='sidecar-errored'),
])
def test_a_sidecar_is_clean_when_nothing_in_it_errored(report, clean):
    assert report.clean is clean


def test_an_entry_dict_carries_only_the_keys_that_say_something():
    assert _entry(kind=ResyncKind.FAST_FORWARD, added=('cap-a',)).to_dict() == {
        'sidecar': SIDECAR, 'label': LABEL, 'task_id': '7', 'kind': 'fast_forward',
        'added': ['cap-a'], 'removed': [], 'changed': [], 'written': False,
    }
    skipped = _entry(skipped=SkipReason.BINDING_MISMATCH, invalid_stamp='main_at_stamp: missing').to_dict()
    assert (skipped['kind'], skipped['skipped'], skipped['invalid_stamp']) == (
        None, 'binding_mismatch', 'main_at_stamp: missing',
    )



# ---------------------------------------------------------------------------
# resync_capability_manifests, end to end (step-7).
# ---------------------------------------------------------------------------

_FOO = sidecar_rel('foo')
_BAR = sidecar_rel('bar')


@pytest.fixture
def main_repo(tmp_path: Path) -> Path:
    main = tmp_path / 'main'
    main.mkdir()
    _init_git_repo(main)
    return main


def _grep_entry(cap):
    name, pattern = cap
    return DeliveredCheckMeta.model_validate(
        {'name': name, 'kind': 'grep', 'pattern': pattern, 'expect': 'present', 'paths': ['seed.txt']}
    ).model_dump()


async def _resync(stack, root, **args):
    return await stack.call('resync_capability_manifests', {'project_root': str(root), **args})


def _sole_entry(report, sidecar=_FOO):
    """The one entry of *sidecar*'s report; asserts the pass recorded no error."""
    assert report['errors'] == [], report
    (sidecar_report,) = [s for s in report['sidecars'] if s['path'] == sidecar]
    assert sidecar_report['errors'] == [], report
    (entry,) = sidecar_report['entries']
    return entry


def _append(root, stem, task_id, caps, label='alpha'):
    write_prd_family(root, stem, [(label, task_id, caps)])
    return commit_all(root, f'edit {stem}')


@pytest.mark.asyncio
async def test_an_appended_capability_reaches_the_producer(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        head = _append(main_repo, 'foo', task_id, [FIRST, SECOND])
        sidecar_bytes = (main_repo / _FOO).read_bytes()

        report = await _resync(stack, main_repo)

        assert _sole_entry(report) == {
            'sidecar': _FOO, 'label': 'alpha', 'task_id': task_id, 'kind': 'fast_forward',
            'added': ['second_cap'], 'removed': [], 'changed': [], 'written': True,
        }
        assert report['commit'] == head
        metadata = await task_metadata(stack, main_repo, task_id)
        assert check_names(metadata) == ['first_cap', 'second_cap']
        both = [_grep_entry(FIRST), _grep_entry(SECOND)]
        assert metadata['delivered_checks_stamp'] == {
            'sidecar': _FOO, 'label': 'alpha', 'sidecar_digest': checks_digest(both),
            'copied_digest': checks_digest(both), 'main_at_stamp': head,
        }
        assert (main_repo / _FOO).read_bytes() == sidecar_bytes


@pytest.mark.asyncio
async def test_a_second_pass_is_in_sync_and_writes_nothing(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        _append(main_repo, 'foo', task_id, [FIRST, SECOND])
        await _resync(stack, main_repo)
        before = await task_metadata(stack, main_repo, task_id)

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['kind'], entry['written']) == ('in_sync', False)
        assert await task_metadata(stack, main_repo, task_id) == before


@pytest.mark.asyncio
async def test_a_task_record_repair_is_never_overwritten(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        repaired = {**_grep_entry(FIRST), 'pattern': 'RepairedFutureSymbol'}
        updated = await stack.call('update_task', {
            'id': task_id, 'project_root': str(main_repo),
            'metadata': {'delivered_checks': [repaired]}, 'metadata_mode': 'merge',
        })
        assert updated.get('success', True) is not False and 'error' not in updated, updated
        _append(main_repo, 'foo', task_id, [FIRST, SECOND])

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['kind'], entry['written']) == ('diverged', False)
        assert [c['name'] for c in entry['sidecar_checks']] == ['first_cap', 'second_cap']
        assert entry['metadata_checks'] == [repaired]
        metadata = await task_metadata(stack, main_repo, task_id)
        assert metadata['delivered_checks'] == [repaired]


@pytest.mark.asyncio
async def test_a_terminal_producer_is_reported_never_written(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        cancelled = await stack.call('set_task_status', {
            'id': task_id, 'status': 'cancelled', 'project_root': str(main_repo),
            'cancel_reason': {'kind': 'moot', 'note': 'superseded in a test'},
        })
        assert 'error' not in cancelled, cancelled
        before = await task_metadata(stack, main_repo, task_id)
        _append(main_repo, 'foo', task_id, [FIRST, SECOND])

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['kind'], entry['written'], entry['skipped']) == ('fast_forward', False, 'terminal')
        assert await task_metadata(stack, main_repo, task_id) == before


@pytest.mark.asyncio
async def test_only_the_new_entries_are_polarity_screened(main_repo: Path) -> None:
    """An existing check that now lints vacuous is kept: only what the write adds is screened.

    FIRST's symbol lands on main after the stamp, as a partly landed producer
    does, so screening the whole target would refuse FIRST as
    vacuous_present and drop a check the producer already carries.
    """
    vacuous = ('vacuous_cap', VACUOUS_PATTERN)
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        seed = main_repo / 'seed.txt'
        seed.write_text(f'{seed.read_text(encoding="utf-8")}{FIRST[1]}\n', encoding='utf-8')
        commit_all(main_repo, 'the producer lands first_cap')
        _append(main_repo, 'foo', task_id, [FIRST, vacuous, SECOND])

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['kind'], entry['written']) == ('fast_forward', True)
        assert [(r['name'], r['code']) for r in entry['refused']] == [('vacuous_cap', 'vacuous_present')]
        metadata = await task_metadata(stack, main_repo, task_id)
        assert check_names(metadata) == ['first_cap', 'second_cap']
        assert metadata['delivered_checks'][0] == _grep_entry(FIRST)


@pytest.mark.asyncio
async def test_the_working_tree_is_never_read(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        write_prd_family(main_repo, 'foo', [('alpha', task_id, [FIRST, SECOND])])

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['kind'], entry['written']) == ('in_sync', False)
        assert check_names(await task_metadata(stack, main_repo, task_id)) == ['first_cap']


@pytest.mark.asyncio
async def test_a_block_whose_label_the_task_does_not_carry_is_skipped(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        _append(main_repo, 'foo', task_id, [FIRST, SECOND], label='beta')

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['label'], entry['written'], entry['skipped']) == ('beta', False, 'binding_mismatch')
        assert check_names(await task_metadata(stack, main_repo, task_id)) == ['first_cap']


@pytest.mark.asyncio
async def test_a_block_in_a_sidecar_the_tasks_prd_does_not_derive_is_skipped(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        write_prd_family(main_repo, 'bar', [('alpha', task_id, [FIRST, SECOND])])
        commit_all(main_repo, 'bar binds the foo producer by hand')

        report = await _resync(stack, main_repo)

        bar = _sole_entry(report, _BAR)
        assert (bar['written'], bar['skipped']) == (False, 'binding_mismatch')
        assert _sole_entry(report, _FOO)['kind'] == 'in_sync'
        assert check_names(await task_metadata(stack, main_repo, task_id)) == ['first_cap']


@pytest.mark.asyncio
async def test_dry_run_reports_and_writes_nothing(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        before = await task_metadata(stack, main_repo, task_id)
        _append(main_repo, 'foo', task_id, [FIRST, SECOND])

        entry = _sole_entry(await _resync(stack, main_repo, dry_run=True))

        assert (entry['kind'], entry['written'], entry['added']) == ('fast_forward', False, ['second_cap'])
        assert await task_metadata(stack, main_repo, task_id) == before


@pytest.mark.asyncio
async def test_sidecar_paths_restricts_the_pass(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        foo_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        bar_id = await stamped_producer(stack, main_repo, 'bar', [FIRST])
        write_prd_family(main_repo, 'foo', [('alpha', foo_id, [FIRST, SECOND])])
        write_prd_family(main_repo, 'bar', [('alpha', bar_id, [FIRST, THIRD])])
        commit_all(main_repo, 'edit both')
        missing = 'plans/nope-prd.capability-manifest.yaml'

        report = await _resync(stack, main_repo, sidecar_paths=[_FOO, missing])

        assert [s['path'] for s in report['sidecars']] == [_FOO]
        assert _sole_entry({**report, 'errors': []})['written'] is True
        assert len(report['errors']) == 1 and missing in report['errors'][0], report
        assert check_names(await task_metadata(stack, main_repo, foo_id)) == ['first_cap', 'second_cap']
        assert check_names(await task_metadata(stack, main_repo, bar_id)) == ['first_cap']


@pytest.mark.asyncio
async def test_a_rejected_write_is_reported_not_dropped(main_repo: Path, monkeypatch) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        _append(main_repo, 'foo', task_id, [FIRST, SECOND])
        rejection = {'error': 'backlog exceeded', 'error_type': 'ReconciliationBacklogExceeded'}
        monkeypatch.setattr(stack.interceptor, 'update_task', AsyncMock(return_value=rejection))

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['kind'], entry['written']) == ('fast_forward', False)
        assert len(entry['errors']) == 1 and 'backlog exceeded' in entry['errors'][0], entry
        assert check_names(await task_metadata(stack, main_repo, task_id)) == ['first_cap']


@pytest.mark.asyncio
async def test_a_stamp_main_has_not_received_yet_is_awaiting_landing(tmp_path: Path) -> None:
    main = tmp_path / 'main'
    main.mkdir()
    _init_git_repo(main)
    async with hermetic_task_stack(main) as stack:
        task_id = await stamped_producer(stack, main, 'foo', [FIRST])
        wt = tmp_path / 'wt'
        git_stdout(main, 'worktree', 'add', '-q', '-b', 'prd/foo-amend', str(wt))
        write_prd_family(wt, 'foo', [('alpha', task_id, [FIRST, SECOND])])
        commit_all(wt, 'amend foo in the decompose worktree')
        restamped = await stack.call('commit_planning', {
            'project_root': str(main), 'task_ids': task_id, 'manifest_root': str(wt),
        })
        assert 'manifest_stamping_action_required' not in restamped, restamped
        assert check_names(await task_metadata(stack, main, task_id)) == ['first_cap', 'second_cap']

        entry = _sole_entry(await _resync(stack, main))

        assert (entry['kind'], entry['written']) == ('awaiting_landing', False)
        assert check_names(await task_metadata(stack, main, task_id)) == ['first_cap', 'second_cap']

        git_stdout(main, 'merge', '-q', '--no-edit', 'prd/foo-amend')
        entry = _sole_entry(await _resync(stack, main))

        assert (entry['kind'], entry['written']) == ('in_sync', False)


_RESYNC_LOGGER = 'fused_memory.server.manifest_resync'


async def _repair(stack, root, task_id, entries):
    updated = await stack.call('update_task', {
        'id': task_id, 'project_root': str(root), 'metadata': {'delivered_checks': entries}, 'metadata_mode': 'merge',
    })
    assert updated.get('success', True) is not False and 'error' not in updated, updated


@pytest.mark.asyncio
async def test_a_block_bound_to_a_missing_task_is_skipped_not_errored(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        write_prd_family(main_repo, 'foo', [('alpha', 999999, [FIRST])])
        commit_all(main_repo, 'bind a task that does not exist')

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['kind'], entry['written'], entry['skipped']) == (None, False, 'task_not_found')
        assert 'errors' not in entry


@pytest.mark.asyncio
async def test_an_invalid_stamp_is_reported_and_the_unstamped_rule_applies(
    main_repo: Path, monkeypatch, caplog: pytest.LogCaptureFixture,
) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        _append(main_repo, 'foo', task_id, [FIRST, SECOND])
        real_get = stack.interceptor.get_task

        async def with_a_broken_stamp(task_id, project_root, *args, **kwargs):
            task = await real_get(task_id, project_root, *args, **kwargs)
            stamp = dict(task['metadata']['delivered_checks_stamp'])
            del stamp['main_at_stamp']
            return {**task, 'metadata': {**task['metadata'], 'delivered_checks_stamp': stamp}}

        monkeypatch.setattr(stack.interceptor, 'get_task', with_a_broken_stamp)
        caplog.set_level(logging.WARNING, logger=_RESYNC_LOGGER)

        entry = _sole_entry(await _resync(stack, main_repo, dry_run=True))

        assert (entry['kind'], entry['added']) == ('fast_forward', ['second_cap'])
        assert 'main_at_stamp' in entry['invalid_stamp']
        assert any('does not validate' in r.getMessage() for r in caplog.records), caplog.text


@pytest.mark.asyncio
async def test_a_repair_landing_during_the_pass_is_never_overwritten(main_repo: Path, monkeypatch) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        _append(main_repo, 'foo', task_id, [FIRST, SECOND])
        repaired = {**_grep_entry(FIRST), 'pattern': 'RepairedFutureSymbol'}
        real_get = stack.interceptor.get_task
        landed: list[bool] = []

        async def read_then_repair(task_id, project_root, *args, **kwargs):
            """The pass's first read, then a repair lands before the pass writes."""
            task = await real_get(task_id, project_root, *args, **kwargs)
            if not landed:
                landed.append(True)
                await stack.interceptor.update_task(
                    task_id, project_root, metadata=json.dumps({'delivered_checks': [repaired]}), metadata_mode='merge',
                )
            return task

        monkeypatch.setattr(stack.interceptor, 'get_task', read_then_repair)

        entry = _sole_entry({'errors': [], 'sidecars': [
            {**s, 'errors': []} for s in (await _resync(stack, main_repo))['sidecars']
        ]})

        assert (entry['kind'], entry['written']) == ('fast_forward', False)
        assert len(entry['errors']) == 1 and 'changed between the read and the write' in entry['errors'][0]
        assert (await task_metadata(stack, main_repo, task_id))['delivered_checks'] == [repaired]
        assert _sole_entry(await _resync(stack, main_repo))['kind'] == 'diverged'


@pytest.mark.asyncio
async def test_a_terminal_diverged_block_is_logged_at_info_naming_the_skip(
    main_repo: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        await _repair(stack, main_repo, task_id, [{**_grep_entry(FIRST), 'pattern': 'RepairedFutureSymbol'}])
        cancelled = await stack.call('set_task_status', {
            'id': task_id, 'status': 'cancelled', 'project_root': str(main_repo),
            'cancel_reason': {'kind': 'moot', 'note': 'superseded in a test'},
        })
        assert 'error' not in cancelled, cancelled
        _append(main_repo, 'foo', task_id, [FIRST, SECOND])
        caplog.set_level(logging.INFO, logger=_RESYNC_LOGGER)

        entry = _sole_entry(await _resync(stack, main_repo))

        assert (entry['kind'], entry['skipped']) == ('diverged', 'terminal')
        lines = [(r.levelno, r.getMessage()) for r in caplog.records if r.name == _RESYNC_LOGGER]
        assert (logging.INFO, f'resync_sidecars: {_FOO} label alpha (task {task_id}) is diverged '
                '(skipped: terminal)') in lines
        assert not [line for level, line in lines if level >= logging.WARNING], lines


@pytest.mark.parametrize('stage_list', ['STAGE1_DISALLOWED', 'STAGE2_DISALLOWED', 'STAGE3_DISALLOWED'])
def test_the_tool_is_denied_to_every_reconciliation_stage(stage_list):
    assert 'mcp__fused-memory__resync_capability_manifests' in getattr(cli_stage_runner, stage_list)
