"""`client-feed dump-sources`: every store source read under one policy's root, printed as JSON."""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from _git_repo import make_repo
from _stores import EscalationQueueDir, RunsDb, TasksDb

from client_feed.cli import main

pytestmark = pytest.mark.medium

SHA = 'e' * 40
X_PRD = '# X plan /home/leo/secret\n\nStatus: draft.\n\n## 1. Goal\n\nThe goal paragraph.\n'
FORBIDDEN_KEYS = frozenset({'description', 'details', 'test_strategy', 'metadata'})


def keys(value: Any) -> Iterator[str]:
    if isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from keys(item)
    elif isinstance(value, list):
        for item in value:
            yield from keys(item)


def write_policy(tmp_path: Path, root: Path) -> Path:
    out_dir = tmp_path / 'out'
    out_dir.mkdir(exist_ok=True)
    config = tmp_path / 'policy.yaml'
    config.write_text(
        yaml.safe_dump({
            'project_id': 'acme',
            'project_root': str(root),
            'out_dir': str(out_dir),
            'in_dir': str(tmp_path / 'in'),
            'visible_globs': ['plans/**'],
        })
    )
    return config


@pytest.fixture
def root(tmp_path: Path) -> Path:
    repo = make_repo(tmp_path / 'root')
    repo.write('plans/x-prd.md', X_PRD)
    repo.commit('prd', when=datetime(2026, 10, 1, tzinfo=UTC))
    return repo.root


@pytest.fixture
def config(tmp_path: Path, root: Path) -> Path:
    tasks = TasksDb.create(root)
    tasks.add(
        9,
        title='Unblock /home/leo/x',
        status='blocked',
        updated_at='2026-10-02T09:00:00.000Z',
        description='SECRET-DESC',
        details='SECRET-DETAILS',
        test_strategy='SECRET-TS',
        metadata={'prd_path': 'plans/x-prd.md', 'dry_run_proposals': 'SECRET'},
    )
    tasks.add(10, title='Land it', updated_at='2026-10-02T10:00:00.000Z')
    EscalationQueueDir.create(root).write('esc-9-1', task_id='9', level=2)
    runs = RunsDb.create(root)
    paused_at = datetime.now(UTC) - timedelta(hours=3)
    earlier = paused_at - timedelta(hours=1)
    runs.emit('phase_enter', at=earlier, task_id='9', phase='execute')
    runs.emit(
        'merge_finalized', at=earlier, task_id='10', phase='merge',
        data={'state': 'done', 'merge_sha': SHA, 'reason': 'SECRET-REASON'},
    )
    runs.emit('merge_blocked', at=earlier, task_id='9', data={'reason': 'SECRET-REASON /home/x'})
    runs.emit('scheduler_paused', at=paused_at, data={'reason': 'SECRET-REASON'})
    return write_policy(tmp_path, root)


def dump(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = main(['dump-sources', *argv])
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def test_the_dump_carries_every_source_and_no_secret(
    config: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = dump(capsys, '--config', str(config))

    assert (code, err) == (0, '')
    assert 'SECRET' not in out
    assert '/home/' not in out
    document = json.loads(out)
    assert FORBIDDEN_KEYS.isdisjoint(keys(document))
    assert document['factory']['scheduler'] == 'paused'
    assert document['factory']['idle_seconds'] >= 10800
    tasks = {row['task_id']: row for row in document['tasks']['rows']}
    assert tasks[9]['waiting_on'] == 'leo'
    assert document['escalations'] == {
        'by_task': {'9': [{'escalation_id': 'esc-9-1', 'level': 2}]},
        'skipped': [],
    }
    assert tasks[9]['title'] == 'Unblock [path]'
    assert document['prds']['found'] == [
        {'prd_path': 'plans/x-prd.md', 'title': 'X plan [path]', 'excerpt': 'The goal paragraph.'}
    ]
    landed = [event for event in document['events']['events'] if 'task_ids' in event]
    assert [(event['commit'], event['task_ids']) for event in landed] == [(SHA, [10])]
    assert document['reviews'] == {'10': 'not_recorded'}
    assert len(document['head']) == 40


def test_the_limit_bounds_the_event_batch(
    config: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _ = dump(capsys, '--config', str(config), '--limit', '1')

    batch = json.loads(out)['events']
    assert code == 0
    assert len(batch['events']) == 1
    assert batch['has_more'] is True


def test_the_cursor_skips_events_already_read(
    config: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _, first, _ = dump(capsys, '--config', str(config), '--limit', '1')
    cursor = json.loads(first)['events']['cursor']

    _, second, _ = dump(capsys, '--config', str(config), '--after-id', str(cursor))

    assert [event['event_id'] for event in json.loads(second)['events']['events']] == [2]


def test_a_malformed_escalation_record_is_named_and_the_rest_still_dump(
    root: Path, config: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    EscalationQueueDir.create(root).write_raw('esc-9-2.json', '{"summary": "SECRET')

    code, out, _ = dump(capsys, '--config', str(config))

    escalations = json.loads(out)['escalations']
    assert code == 0
    assert 'SECRET' not in out
    assert escalations['skipped'] == [{'name': 'esc-9-2.json', 'reason': 'malformed_record'}]
    assert escalations['by_task'] == {'9': [{'escalation_id': 'esc-9-1', 'level': 2}]}


def test_a_refused_policy_exits_1_with_nothing_on_stdout(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    not_a_repo = tmp_path / 'plain'
    not_a_repo.mkdir()

    code, out, err = dump(capsys, '--config', str(write_policy(tmp_path, not_a_repo)))

    assert (code, out) == (1, '')
    assert 'project_root' in err


def test_a_missing_store_exits_1_naming_it(
    tmp_path: Path, root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    TasksDb.create(root)
    EscalationQueueDir.create(root)

    code, out, err = dump(capsys, '--config', str(write_policy(tmp_path, root)))

    assert (code, out) == (1, '')
    assert 'events' in err
    assert 'data/orchestrator/runs.db' in err


def test_a_missing_escalation_queue_exits_1_naming_it(
    tmp_path: Path, root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    TasksDb.create(root)
    RunsDb.create(root)

    code, out, err = dump(capsys, '--config', str(write_policy(tmp_path, root)))

    assert (code, out) == (1, '')
    assert 'events' in err
    assert 'data/escalations' in err


_T0 = datetime(2026, 10, 1, 10, 0, tzinfo=UTC)
_SHA_A = 'a' * 40
_SHA_B = 'b' * 40
_SHA_C = 'c' * 40


def _at(seconds: int) -> datetime:
    return _T0 + timedelta(seconds=seconds)


@pytest.fixture
def characterized(tmp_path: Path, root: Path) -> Path:
    """Every mapped event shape, both skip reasons, the scheduler fold and the review aggregate."""
    TasksDb.create(root)
    EscalationQueueDir.create(root)
    runs = RunsDb.create(root)
    runs.emit('phase_enter', at=_at(0), task_id='9', phase='execute')
    runs.emit('phase_enter', at=_at(1), phase='execute')
    runs.emit('merge_finalized', at=_at(2), task_id='10', data={'state': 'done', 'merge_sha': _SHA_A})
    runs.emit('merge_finalized', at=_at(3), task_id='11', data={'state': 'blocked', 'merge_sha': None})
    runs.emit(
        'train_merged', at=_at(4),
        data={'member_task_ids': ['12', '13'], 'merge_commit_sha': _SHA_B, 'extra': 'dropped'},
    )
    runs.emit(
        'merge_verify', at=_at(5), task_id='10',
        data={'passed': True, 'duration_ms': 1200, 'merge_sha': _SHA_A},
    )
    runs.emit('workflow_verify', at=_at(6), task_id='9', data={'passed': False, 'tip_sha': _SHA_C})
    runs.emit('merge_verify', at=_at(7), task_id='10', data={'passed': True, 'merge_sha': 'not-a-sha'})
    runs.emit('phase_enter', at='2026-10-01T10:00:08', task_id='9', phase='verify')
    runs.emit('phase_exit', at=_at(9), task_id='9', phase='execute')
    runs.emit('scheduler_paused', at=_at(10), data={'reason': 'held'})
    runs.emit('scheduler_pause_restored', at=_at(11), data={'reasserted': False})
    runs.emit('scheduler_paused', at=_at(12), data={'reason': 'held again'})
    review = {'blocking_count': 2, 'suggestion_count': 3, 'by_category': {'style': 1}}
    runs.emit('review_completed', at=_at(13), task_id='10', data={'cycle': 1, **review})
    runs.emit('review_completed', at=_at(14), task_id='10', data={'cycle': 2, **review, 'blocking_count': 0})
    runs.emit('review_completed', at=_at(15), task_id='12', data={'cycle': 1, **review})
    runs.task_result(10, review_cycles=1, run_id='run-1')
    runs.task_result(10, review_cycles=4, run_id='run-2')
    runs.task_result(12, review_cycles=0, run_id='run-1')
    runs.emit('merge_blocked', at=_at(16), task_id='9', data={'reason': 'free text'})
    return write_policy(tmp_path, root)


# The dump-sources output of the `characterized` store, written from the client
# feed's own-SQL readers before task 9895 moved them onto shared.runs_read.
_CHARACTERIZED: dict[str, Any] = {'events': {'events': [{'event_id': 1,
                        'at': '2026-10-01T10:00:00Z',
                        'task_id': 9,
                        'phase': 'execute',
                        'entered': True},
                       {'event_id': 3,
                        'at': '2026-10-01T10:00:02Z',
                        'commit': 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                        'task_ids': [10]},
                       {'event_id': 5,
                        'at': '2026-10-01T10:00:04Z',
                        'commit': 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
                        'task_ids': [12, 13]},
                       {'event_id': 6,
                        'at': '2026-10-01T10:00:05Z',
                        'kind': 'merge',
                        'passed': True,
                        'duration_ms': 1200,
                        'commit': 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                        'task_id': 10},
                       {'event_id': 7,
                        'at': '2026-10-01T10:00:06Z',
                        'kind': 'task',
                        'passed': False,
                        'duration_ms': None,
                        'commit': 'cccccccccccccccccccccccccccccccccccccccc',
                        'task_id': 9},
                       {'event_id': 10,
                        'at': '2026-10-01T10:00:09Z',
                        'task_id': 9,
                        'phase': 'execute',
                        'entered': False}],
            'skipped': [{'event_id': 8,
                         'event_type': 'merge_verify',
                         'reason': 'malformed_payload'},
                        {'event_id': 9, 'event_type': 'phase_enter', 'reason': 'bad_timestamp'}],
            'cursor': 10,
            'has_more': False},
 'reviews': {'10': {'cycles': 5,
                    'blocking_count': 0,
                    'suggestion_count': 3,
                    'by_category': {'style': 1}},
             '12': {'cycles': 1,
                    'blocking_count': 2,
                    'suggestion_count': 3,
                    'by_category': {'style': 1}},
             '13': 'not_recorded'},
 'factory': {'scheduler': 'paused',
             'since': '2026-10-01T10:00:12Z',
             'last_event_at': '2026-10-01T10:00:16Z'}}


def test_the_events_reviews_and_factory_sections_are_characterized(
    characterized: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Captured from the pre-read-model client feed (task 9895); the move must not change it."""
    code, out, err = dump(capsys, '--config', str(characterized))

    assert (code, err) == (0, '')
    document = json.loads(out)
    factory = dict(document['factory'])
    factory.pop('idle_seconds')
    assert {
        'events': document['events'],
        'reviews': document['reviews'],
        'factory': factory,
    } == _CHARACTERIZED
