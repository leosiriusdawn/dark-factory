"""scripts/followup_filing_shape_report.py: the follow-up filing shape observation report (task 8421).

plans/follow-up-filing-shape-prd.md §6 row θ and decision 17. Drives the
script's public seam, ``main(argv)`` and what it prints, over fixture project
roots: a tasks.db built from ``shared.task_store_schema.TASK_STORE_DDL``, a
runs.db written by ``shared.runs_read.fixture.write_runs_db_fixture`` and a
combine-audit JSONL. Figures are asserted on the ``--json`` payload; the text
output is checked only for its section headings and the not-written marker.
The definitions under test are the script's module docstring.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import followup_filing_shape_report
import pytest
from shared.project_id import project_id_for_root
from shared.project_layout import runs_db, tasks_db
from shared.run_events import EventType
from shared.runs_read.fixture import write_runs_db_fixture
from shared.task_store_schema import TASK_STORE_DDL

SINCE = datetime(2026, 12, 3, tzinfo=UTC)
UNTIL = datetime(2026, 12, 17, tzinfo=UTC)
INSIDE = SINCE + timedelta(days=5)
"""When the window's records happen."""
BEFORE = SINCE - timedelta(days=3)
"""When the records of a producer that wrote only before the window happen."""

NOT_WRITTEN = 'producer_not_written'
MEASURED = 'measured'
MARKER = 'producer has not written'

PRODUCERS = frozenset({
    'declared_scope_stamps',
    'followup_items',
    'combine_item_fields',
    'batch_internal_folds',
    'followup_hold_records',
    'followup_hold_promotions',
    'declared_scope_outcome_events',
    'merge_finalized_events',
})
SERIES = frozenset({'bundles', 'landings', 'held', 'promotions', 'confusion', 'combines', 'batch_folds'})


def _iso(value: datetime) -> str:
    return value.isoformat()


# --- fixture builders -------------------------------------------------------------


def _task(
    task_id: int,
    *,
    status: str = 'pending',
    priority: str | None = 'medium',
    created: datetime | str | None = INSIDE,
    metadata: Mapping[str, object] | str | None = None,
) -> dict[str, object]:
    """One tasks row; a str *metadata* is stored verbatim, so a test can store undecodable JSON."""
    return {'id': task_id, 'status': status, 'priority': priority, 'created': created, 'metadata': metadata or {}}


def _item(n: int, *, origin: str = '1') -> dict[str, object]:
    """A valid ``shared.followup_items.FollowupItem`` as stored."""
    return {'key': f'k{origin}-{n}', 'summary': f'observation {n}', 'files': [f'src/m{n}.py'], 'origin_task': origin}


def _items(count: int, *, origin: str = '1') -> list[dict[str, object]]:
    return [_item(n, origin=origin) for n in range(count)]


def _stamp(band: str = 'narrow', files: int = 1, text_chars: int = 100) -> dict[str, object]:
    """A valid ``shared.declared_scope.DeclaredScope`` as stored."""
    return {'band': band, 'files': files, 'text_chars': text_chars, 'basis': 'submit', 'rule': 'v1'}


def _holder(project_id: str = 'proj') -> dict[str, object]:
    return {'followup_holder': {'project_id': project_id, 'minted_at': _iso(BEFORE)}}


def _hold(holder: int, held_at: datetime, *, by: str | None = None, at: datetime | None = None) -> dict[str, object]:
    record: dict[str, object] = {'holder': holder, 'held_at': _iso(held_at)}
    if by is not None:
        record['promoted'] = {'by': by, 'at': _iso(at or held_at), 'ref': None}
    return {'followup_hold': record}


def _event(event_type: EventType, at: datetime, task_id: str | None = None, **data: object) -> dict[str, object]:
    return {'timestamp': _iso(at), 'task_id': task_id, 'event_type': event_type, 'data': data}


def _outcome(at: datetime, band: str | None, *, files_at_stamp: int | None = 1,
             lines_nontest: int | None = 10, task_id: str = '1') -> dict[str, object]:
    return _event(
        EventType.declared_scope_outcome, at, task_id, band=band, files_at_stamp=files_at_stamp,
        files_post_plan=files_at_stamp, files_landed=1, lines_total=lines_nontest, lines_nontest=lines_nontest,
    )


def _finalized(task_id: str, at: datetime, state: str = 'done') -> dict[str, object]:
    return _event(EventType.merge_finalized, at, task_id, state=state)


def _make_root(
    base: Path,
    name: str = 'proj',
    *,
    tasks: Iterable[Mapping[str, object]] = (),
    dependencies: Iterable[tuple[int, int]] = (),
    events: Sequence[Mapping[str, object]] | None = None,
) -> Path:
    """A project root holding a tasks.db and, when *events* is given, a runs.db."""
    root = base / name
    path = tasks_db(root)
    path.parent.mkdir(parents=True)
    conn = sqlite3.connect(path)
    try:
        conn.executescript(TASK_STORE_DDL)
        for task in tasks:
            metadata = task['metadata']
            created = task['created']
            conn.execute(
                'INSERT INTO tasks (id, title, status, priority, metadata, updated_at, created_at)'
                ' VALUES (?, ?, ?, ?, ?, ?, ?)',
                (task['id'], f"task {task['id']}", task['status'], task['priority'],
                 metadata if isinstance(metadata, str) else json.dumps(metadata), _iso(UNTIL),
                 _iso(created) if isinstance(created, datetime) else created),
            )
        conn.executemany('INSERT INTO dependencies (task_id, depends_on) VALUES (?, ?)', list(dependencies))
        conn.commit()
    finally:
        conn.close()
    if events is not None:
        write_runs_db_fixture(runs_db(root), events=events)
    return root


def _audit_row(
    at: datetime,
    *,
    project_id: str = 'proj',
    action: str | None = 'combine',
    batch_internal: bool | None = False,
    before: int | None = 1,
    after: int = 2,
    refused_reason: str | None = None,
) -> dict[str, object]:
    """One combine-audit row as fused-memory's ``_append_combine_audit`` writes it.

    ``before=None`` writes a legacy row, from before the item fields existed.
    """
    row: dict[str, object] = {'ts': _iso(at), 'project_id': project_id, 'target_id': '1'}
    if before is not None:
        row.update({
            'action': action, 'batch_internal': batch_internal,
            'items_before': [f'b{n}' for n in range(before)], 'items_after': [f'a{n}' for n in range(after)],
        })
    if refused_reason is not None:
        row['refused_reason'] = refused_reason
    return row


def _write_audit(path: Path, rows: Iterable[Mapping[str, object] | str]) -> Path:
    """A combine-audit JSONL; a str row is written verbatim, so a test can write an undecodable line."""
    path.write_text(''.join(f'{row if isinstance(row, str) else json.dumps(row)}\n' for row in rows))
    return path


# --- running the report -----------------------------------------------------------


def _argv(roots: Sequence[Path], audit: Path, *extra: str) -> list[str]:
    window = [] if any(flag in extra for flag in ('--since', '--until', '--days')) else [
        '--since', _iso(SINCE), '--until', _iso(UNTIL),
    ]
    return [*(arg for root in roots for arg in ('--project-root', str(root))), '--combine-audit', str(audit),
            *window, *extra]


def _exit_code(argv: Sequence[str]) -> int:
    """main's exit code, whether it returns it or argparse raises SystemExit with it."""
    try:
        return followup_filing_shape_report.main(list(argv))
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else 1


def _report(capsys: pytest.CaptureFixture[str], roots: Sequence[Path], audit: Path, *extra: str) -> dict:
    code = followup_filing_shape_report.main(_argv(roots, audit, '--json', *extra))
    out = capsys.readouterr().out
    assert code == 0, out
    return json.loads(out)


def _text(capsys: pytest.CaptureFixture[str], roots: Sequence[Path], audit: Path, *extra: str) -> str:
    code = followup_filing_shape_report.main(_argv(roots, audit, *extra))
    out = capsys.readouterr().out
    assert code == 0, out
    return out


def _project(report: Mapping, root: Path) -> dict:
    return report['projects'][project_id_for_root(root)]


def _series_sections(text: str) -> list[str]:
    """The text's ``### `` sections other than the producer census, one per series."""
    sections = text.split('\n### ')[1:]
    return [section for section in sections if not section.startswith('Producer census')]


# --- (a)-(e): producer states and the CLI contract ------------------------------------


def test_a_root_where_no_producer_wrote_reads_not_written_everywhere(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1), _task(2, status='done', priority='low')])
    audit = tmp_path / 'combine_audit.jsonl'

    project = _project(_report(capsys, [root], audit), root)

    assert set(project['producers']) == PRODUCERS
    assert {name: entry['producer_records'] for name, entry in project['producers'].items()} == dict.fromkeys(
        PRODUCERS, 0,
    )
    assert set(project['series']) == SERIES
    for name, series in project['series'].items():
        assert series['state'] == NOT_WRITTEN, name
        assert series['producer'] in PRODUCERS, name
        assert series['producer_records'] == 0, name

    sections = _series_sections(_text(capsys, [root], audit))
    assert len(sections) == len(SERIES)
    assert all(MARKER in section for section in sections), sections


def _every_producer_wrote_before_the_window(base: Path, name: str = 'proj') -> Path:
    holder = 10
    return _make_root(
        base,
        name,
        tasks=[
            _task(1, created=BEFORE, metadata={'declared_scope': _stamp(), 'followup_items': _items(2)}),
            _task(holder, metadata=_holder()),
            _task(11, status='done', created=BEFORE, metadata=_hold(holder, BEFORE)),
            _task(12, status='pending', created=BEFORE,
                  metadata=_hold(holder, BEFORE - timedelta(days=1), by='dependent', at=BEFORE)),
        ],
        dependencies=[(11, holder)],
        events=[
            _finalized('1', BEFORE),
            _outcome(BEFORE, 'narrow'),
        ],
    )


def test_producers_that_wrote_only_before_the_window_read_measured(tmp_path, capsys):
    root = _every_producer_wrote_before_the_window(tmp_path)
    audit = _write_audit(tmp_path / 'combine_audit.jsonl', [
        _audit_row(BEFORE),
        _audit_row(BEFORE, batch_internal=True),
    ])

    project = _project(_report(capsys, [root], audit), root)

    assert all(entry['producer_records'] > 0 for entry in project['producers'].values()), project['producers']
    for name, series in project['series'].items():
        assert series['state'] == MEASURED, name
        assert series['producer_records'] > 0, name
        assert series['producer_records'] == project['producers'][series['producer']]['producer_records'], name
        assert series['figures'] is not None, name

    assert MARKER not in _text(capsys, [root], audit)


def test_a_missing_tasks_db_exits_2_naming_it(tmp_path, capsys):
    root = tmp_path / 'proj'
    root.mkdir()

    code = _exit_code(_argv([root], tmp_path / 'combine_audit.jsonl'))

    assert code == 2
    assert str(tasks_db(root)) in capsys.readouterr().err
    assert not tasks_db(root).exists()


def test_a_garbage_tasks_db_exits_2_naming_it(tmp_path, capsys):
    root = tmp_path / 'proj'
    tasks_db(root).parent.mkdir(parents=True)
    tasks_db(root).write_bytes(b'this is not a sqlite database' * 64)

    code = _exit_code(_argv([root], tmp_path / 'combine_audit.jsonl'))

    assert code == 2
    assert str(tasks_db(root)) in capsys.readouterr().err


def test_an_unreadable_runs_db_exits_2_naming_it(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])
    runs_db(root).parent.mkdir(parents=True)
    runs_db(root).write_bytes(b'this is not a sqlite database' * 64)

    code = _exit_code(_argv([root], tmp_path / 'combine_audit.jsonl'))

    assert code == 2
    assert str(runs_db(root)) in capsys.readouterr().err


def test_an_unreadable_combine_audit_exits_2_naming_it(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])
    audit = tmp_path / 'combine_audit.jsonl'
    audit.mkdir()

    code = _exit_code(_argv([root], audit))

    assert code == 2
    assert str(audit) in capsys.readouterr().err


@pytest.mark.parametrize('flags', [
    ('--since', '2026-12-03T00:00:00'),
    ('--since', _iso(SINCE), '--until', '2026-12-17T00:00:00'),
    ('--since', 'yesterday'),
    ('--until', 'not a time'),
])
def test_a_window_bound_that_is_not_aware_iso_exits_2(tmp_path, capsys, flags):
    root = _make_root(tmp_path, tasks=[_task(1)])

    assert _exit_code(_argv([root], tmp_path / 'combine_audit.jsonl', *flags)) == 2


NOW = datetime(2026, 12, 17, 12, 30, tzinfo=UTC)
"""The clock main reads for a window with no --until."""


def _window_at_now(capsys: pytest.CaptureFixture[str], root: Path, audit: Path,
                   *flags: str) -> tuple[datetime, datetime]:
    """The (since, until) main echoes for *flags* when its clock reads NOW."""
    argv = ['--project-root', str(root), '--combine-audit', str(audit), '--json', *flags]
    code = followup_filing_shape_report.main(argv, now=lambda: NOW)
    out = capsys.readouterr().out
    assert code == 0, out
    report = json.loads(out)
    return datetime.fromisoformat(report['since']), datetime.fromisoformat(report['until'])


def test_days_and_until_each_default_the_other_bound(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])
    audit = tmp_path / 'combine_audit.jsonl'

    assert _window_at_now(capsys, root, audit, '--days', '7') == (NOW - timedelta(days=7), NOW)
    assert _window_at_now(capsys, root, audit, '--until', _iso(UNTIL)) == (UNTIL - timedelta(days=14), UNTIL)


def test_the_window_with_no_flags_at_all_is_the_14_days_ending_now(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])

    assert _window_at_now(capsys, root, tmp_path / 'combine_audit.jsonl') == (NOW - timedelta(days=14), NOW)


@pytest.mark.parametrize('flags', [
    ('--since', _iso(SINCE), '--until', _iso(SINCE)),
    ('--since', _iso(UNTIL), '--until', _iso(SINCE)),
], ids=['since-equals-until', 'since-after-until'])
def test_an_empty_window_exits_2_naming_it(tmp_path, capsys, flags):
    root = _make_root(tmp_path, tasks=[_task(1)])

    code = _exit_code(_argv([root], tmp_path / 'combine_audit.jsonl', *flags))

    assert code == 2
    assert 'the window is empty' in capsys.readouterr().err


def test_since_together_with_days_is_refused(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])

    code = _exit_code(_argv([root], tmp_path / 'combine_audit.jsonl', '--since', _iso(SINCE), '--days', '7'))

    assert code == 2
    assert capsys.readouterr().out == ''


def test_the_window_bounds_are_echoed(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])

    report = _report(capsys, [root], tmp_path / 'combine_audit.jsonl')

    assert datetime.fromisoformat(report['since']) == SINCE
    assert datetime.fromisoformat(report['until']) == UNTIL


def test_each_project_root_is_one_section_keyed_by_its_project_id(tmp_path, capsys):
    first = _make_root(tmp_path, 'first-proj', tasks=[_task(1)])
    second = _every_producer_wrote_before_the_window(tmp_path, 'Second_Proj')
    audit = _write_audit(tmp_path / 'combine_audit.jsonl', [
        _audit_row(BEFORE, project_id='second_proj'),
    ])

    report = _report(capsys, [first, second], audit)

    assert list(report['projects']) == ['first_proj', 'second_proj']
    assert report['projects']['first_proj']['root'] == str(first)
    assert report['projects']['second_proj']['root'] == str(second)
    assert report['projects']['first_proj']['producers']['combine_item_fields']['producer_records'] == 0
    assert report['projects']['second_proj']['producers']['combine_item_fields']['producer_records'] == 1


def test_tasks_with_undecodable_metadata_are_counted_and_feed_no_producer(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[
        _task(1, metadata={'declared_scope': _stamp()}),
        # Not a JSON object: a list, not JSON at all, and truncated JSON naming producer keys.
        _task(2, metadata='[1]'),
        _task(3, metadata='not json'),
        _task(4, metadata='{"followup_holder": {"project_id": "proj"}, "followup_items": ['),
    ])

    project = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)

    assert project['undecodable_metadata'] == 3
    assert {name: entry['producer_records'] for name, entry in project['producers'].items()} == {
        **dict.fromkeys(PRODUCERS, 0), 'declared_scope_stamps': 1,
    }
    assert project['series']['bundles']['state'] == NOT_WRITTEN
    assert project['series']['held']['state'] == NOT_WRITTEN


# --- markdown helpers -------------------------------------------------------------------


def _section(text: str, project_id: str, title: str) -> str:
    """The text of the ``### <title>...`` section under the ``## <project_id>`` heading."""
    project = text.split(f'\n## {project_id}\n', 1)[1].split('\n## ', 1)[0]
    return next(section for section in project.split('\n### ')[1:] if section.startswith(title))


def _tables(section: str) -> list[list[dict[str, str]]]:
    """Every markdown table in *section*, each a list of header -> cell rows."""
    tables: list[list[dict[str, str]]] = []
    lines = section.splitlines()
    index = 0
    while index < len(lines):
        if lines[index].startswith('|') and index + 1 < len(lines) and lines[index + 1].startswith('|---'):
            header = [cell.strip() for cell in lines[index].strip('|').split('|')]
            rows = []
            index += 2
            while index < len(lines) and lines[index].startswith('|'):
                rows.append(dict(zip(header, (cell.strip() for cell in lines[index].strip('|').split('|')), strict=True)))
                index += 1
            tables.append(rows)
        else:
            index += 1
    return tables


def _cell(rows: Sequence[Mapping[str, str]], column_part: str) -> str:
    """The one cell of a one-row table whose header contains *column_part*."""
    (row,) = rows
    (value,) = [cell for header, cell in row.items() if column_part in header]
    return value


# --- the bundle series (β) --------------------------------------------------------------


def _bundle_root(base: Path) -> Path:
    return _make_root(base, tasks=[
        _task(1, metadata={'followup_items': _items(1, origin='1')}),
        _task(2, metadata={'followup_items': _items(1, origin='2')}),
        _task(3, created='2026-12-08T00:00:00Z', metadata={'followup_items': _items(2, origin='3')}),
        _task(4, metadata={'followup_items': _items(3, origin='4')}),
        _task(5, created=UNTIL - timedelta(seconds=1), metadata={'followup_items': _items(5, origin='5')}),
        # Filed before --since, and exactly at --until: outside the window.
        _task(6, created=BEFORE, metadata={'followup_items': _items(4, origin='6')}),
        _task(7, created=UNTIL, metadata={'followup_items': _items(4, origin='7')}),
        # No filing time.
        _task(8, created=None, metadata={'followup_items': _items(2, origin='8')}),
        # Undecodable: not a list, and an item missing its fields.
        _task(9, metadata={'followup_items': 'not a list'}),
        _task(10, metadata={'followup_items': [{'key': 'k10'}]}),
        # An empty list is no bundle; an ordinary task is none either.
        _task(11, metadata={'followup_items': []}),
        _task(12),
    ])


def test_the_bundle_series_counts_bundles_and_items_filed_in_the_window(tmp_path, capsys):
    root = _bundle_root(tmp_path)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['bundles']

    assert series['state'] == MEASURED
    assert series['figures'] == {
        'filed': 5,
        'items_filed': 12,
        'items_per_bundle_p50': 2,
        'items_per_bundle_p90': 5,
        'filing_time_unknown': 1,
        'undecodable': 2,
    }


def test_the_bundle_series_renders_its_quantiles(tmp_path, capsys):
    root = _bundle_root(tmp_path)

    section = _section(_text(capsys, [root], tmp_path / 'combine_audit.jsonl'), 'proj', 'Bundles filed')

    (table,) = _tables(section)
    assert _cell(table, 'p50') == '2'
    assert _cell(table, 'p90') == '5'


def test_bundles_filed_only_before_the_window_are_a_measured_zero(tmp_path, capsys):
    root = _every_producer_wrote_before_the_window(tmp_path)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['bundles']

    assert series['state'] == MEASURED
    assert series['figures'] == {
        'filed': 0,
        'items_filed': 0,
        'items_per_bundle_p50': None,
        'items_per_bundle_p90': None,
        'filing_time_unknown': 0,
        'undecodable': 0,
    }


# --- the landings series (merge_finalized) ----------------------------------------------


def _low_fu(task_id: int, *, priority: str = 'low', source: str = 'agent-followup',
            items: int = 0) -> dict[str, object]:
    metadata: dict[str, object] = {'source': source}
    if items:
        metadata['followup_items'] = _items(items, origin=str(task_id))
    return _task(task_id, priority=priority, metadata=metadata)


def _plan(task_id: str, at: datetime, *, role: str = 'task', outcome: str = 'returned',
          held: Sequence[bool] = (True,)) -> dict[str, object]:
    """A verify_admission_plan row; *held* gives each leg's slot_held."""
    return {
        'timestamp': _iso(at), 'task_id': task_id, 'event_type': EventType.verify_admission_plan,
        'data': {'task_id': task_id, 'role': role, 'outcome': outcome,
                 'legs': [{'module': f'm{n}', 'slot_held': slot_held} for n, slot_held in enumerate(held)]},
    }


def _merge_verify(task_id: str, at: datetime) -> dict[str, object]:
    return _event(EventType.merge_verify, at, task_id, passed=True)


def _means(landings: int, *, with_task: int = 0, with_merge: int = 0, task: float | None = None,
           merge: float | None = None, total: float | None = None) -> dict[str, object]:
    return {'landings': landings, 'with_task_verify': with_task, 'with_merge_verify': with_merge,
            'task_verifies': task, 'merge_verifies': merge, 'total_verifies': total}


LANDED_1 = INSIDE
LANDED_2 = INSIDE + timedelta(hours=1)
LANDED_4 = INSIDE + timedelta(hours=3)

LANDING_TASKS = [
    _low_fu(1, items=2),  # low-FU and a bundle
    _low_fu(2, priority='polish'),  # low-FU: blocked, then done twice
    _low_fu(3, items=3),  # landed before --since
    _low_fu(4, priority='medium', items=1),  # a bundle, not low-FU
    _low_fu(5, source='reviewer'),  # low, another source: neither
    _low_fu(6),  # never landed
    _low_fu(7),  # first done before --since, done again inside: no window landing
]

LANDING_EVENTS = [
    _finalized('1', LANDED_1),
    _finalized('2', INSIDE - timedelta(days=1), state='blocked'),
    _finalized('2', LANDED_2),
    _finalized('2', INSIDE + timedelta(days=2)),
    _finalized('3', BEFORE),
    _finalized('4', LANDED_4),
    _finalized('5', INSIDE),
    _finalized('7', BEFORE),
    _finalized('7', INSIDE),
    # Task 1: three task verifies count, at or before its landing.
    _plan('1', LANDED_1 - timedelta(hours=2)),
    _plan('1', LANDED_1 - timedelta(hours=1), held=(False, True)),
    _plan('1', LANDED_1),
    _plan('1', LANDED_1 - timedelta(hours=3), role='background'),
    _plan('1', LANDED_1 - timedelta(hours=3), outcome='raised'),
    _plan('1', LANDED_1 - timedelta(hours=3), held=(False, False)),
    _plan('1', LANDED_1 - timedelta(hours=3), held=()),
    _plan('1', LANDED_1 + timedelta(hours=1)),
    _merge_verify('1', LANDED_1 - timedelta(minutes=30)),
    _merge_verify('1', LANDED_1 - timedelta(minutes=10)),
    _merge_verify('1', LANDED_1 + timedelta(hours=1)),
    # Task 2: one task verify; two merge verifies before its first done.
    _plan('2', INSIDE - timedelta(days=1)),
    _merge_verify('2', INSIDE - timedelta(days=1)),
    _merge_verify('2', LANDED_2 - timedelta(minutes=30)),
    _merge_verify('2', INSIDE + timedelta(days=2)),
    # Task 4: two task verifies, no merge verify.
    _plan('4', LANDED_4 - timedelta(hours=2)),
    _plan('4', LANDED_4 - timedelta(hours=1)),
]


def test_the_landings_series_measures_low_fu_and_bundle_landings_against_the_baselines(tmp_path, capsys):
    root = _make_root(tmp_path, 'dark-factory', tasks=LANDING_TASKS, events=LANDING_EVENTS)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['landings']

    assert series['state'] == MEASURED
    assert series['figures'] == {
        'landings': 4,
        'low_fu_landings': 2,
        'low_fu_landings_per_s5_window': 4.5,
        'bundle_landings': 2,
        'items_landed': 3,
        # Tasks 1, 2, 4 and 5 landed; 5 has no verify event at all, 4 no merge verify.
        'all_verifies': _means(4, with_task=3, with_merge=2, task=1.5, merge=1.0, total=2.5),
        'low_fu_verifies': _means(2, with_task=2, with_merge=2, task=2.0, merge=2.0, total=4.0),
        'bundle_verifies': _means(2, with_task=2, with_merge=1, task=2.5, merge=1.0, total=3.5),
        'baseline': {
            'low_fu_landings_per_s5_window': 230,
            'task_verifies_per_landing': 2.58,
            'merge_verifies_per_landing': 1.36,
            'backfill_held': 1332,
            'total_verifies_per_landing': 3.94,
        },
    }


def test_the_landings_table_renders_coverage_beside_the_means(tmp_path, capsys):
    root = _make_root(tmp_path, 'dark-factory', tasks=LANDING_TASKS, events=LANDING_EVENTS)

    section = _section(_text(capsys, [root], tmp_path / 'combine_audit.jsonl'), 'dark_factory', 'Landings')

    (table,) = _tables(section)
    coverage = {row['landings']: (row['n'], row['with a task verify'], row['with a merge verify']) for row in table}
    assert coverage == {
        'all': ('4', '3', '2'),
        'low-FU': ('2', '2', '2'),
        'bundle': ('2', '2', '1'),
        'S4 baseline': ('-', '-', '-'),
    }
    assert 'floor' in section


def test_a_project_with_no_baseline_reports_none_and_says_so(tmp_path, capsys):
    root = _make_root(tmp_path, 'unbaselined', tasks=LANDING_TASKS, events=LANDING_EVENTS)
    audit = tmp_path / 'combine_audit.jsonl'

    series = _project(_report(capsys, [root], audit), root)['series']['landings']

    assert series['figures']['baseline'] is None
    assert series['figures']['low_fu_landings'] == 2
    assert 'no baseline' in _section(_text(capsys, [root], audit), 'unbaselined', 'Landings')


def test_landings_only_before_the_window_are_a_measured_zero(tmp_path, capsys):
    root = _every_producer_wrote_before_the_window(tmp_path)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['landings']

    assert series['state'] == MEASURED
    assert series['figures'] == {
        'landings': 0,
        'low_fu_landings': 0,
        'low_fu_landings_per_s5_window': 0.0,
        'bundle_landings': 0,
        'items_landed': 0,
        'all_verifies': _means(0),
        'low_fu_verifies': _means(0),
        'bundle_verifies': _means(0),
        'baseline': None,
    }


def test_a_runs_db_with_no_merge_finalized_row_reads_landings_not_written(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=LANDING_TASKS, events=[_plan('1', INSIDE), _merge_verify('1', INSIDE)])

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['landings']

    assert series['state'] == NOT_WRITTEN
    assert series['figures'] is None


# --- the hold series (ε) and promotions (ζ) -----------------------------------------------

CAUSES = ['dependent', 'citation', 'combine', 'pack', 'rider', 'human']
"""shared.followup_hold_records.PromotionCause, in its declared order."""

HOLDER = 100
HOLD_TASKS = [
    _task(HOLDER, metadata=_holder('dark_factory')),
    # Active dependents on the holder: held now.
    _task(101, status='pending', metadata=_hold(HOLDER, INSIDE)),
    _task(102, status='pending', metadata=_hold(HOLDER, BEFORE)),
    _task(103, status='in-progress', metadata=_hold(HOLDER, INSIDE)),
    _task(104, status='blocked'),
    # Settled dependents: history only.
    _task(105, status='done', metadata=_hold(HOLDER, INSIDE, by='dependent', at=INSIDE)),
    _task(106, status='cancelled', metadata=_hold(HOLDER, BEFORE, by='citation', at=BEFORE)),
    # Hold records with no edge on the holder: history, never held now.
    _task(107, status='pending', metadata=_hold(HOLDER, INSIDE, by='human', at=INSIDE)),
    _task(108, status='pending', metadata=_hold(HOLDER, BEFORE, by='combine', at=INSIDE)),
    _task(109, status='pending', metadata=_hold(HOLDER, INSIDE)),
    # A malformed hold record.
    _task(110, status='pending', metadata={'followup_hold': {'holder': HOLDER}}),
    # An edge on a task that is not a holder.
    _task(111, status='pending'),
]
HOLD_EDGES = [(101, HOLDER), (102, HOLDER), (103, HOLDER), (104, HOLDER), (105, HOLDER), (106, HOLDER),
              (111, 101)]


def test_the_held_series_counts_active_dependents_by_edge_and_holds_by_record(tmp_path, capsys):
    root = _make_root(tmp_path, 'dark-factory', tasks=HOLD_TASKS, dependencies=HOLD_EDGES)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']

    assert series['held']['state'] == MEASURED
    assert series['held']['figures'] == {
        'held_now': 4,
        'held_now_pending': 2,
        'baseline_backfill_held': 1332,
        'newly_held': 5,
        'undecodable': 1,
    }


def test_promotions_are_counted_by_cause_all_time_and_in_the_window(tmp_path, capsys):
    root = _make_root(tmp_path, 'dark-factory', tasks=HOLD_TASKS, dependencies=HOLD_EDGES)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['promotions']

    assert series['state'] == MEASURED
    figures = series['figures']
    assert list(figures['all_time']) == CAUSES
    assert list(figures['in_window']) == CAUSES
    assert figures['all_time'] == {
        'dependent': 1, 'citation': 1, 'combine': 1, 'pack': 0, 'rider': 0, 'human': 1,
    }
    assert figures['in_window'] == {
        'dependent': 1, 'citation': 0, 'combine': 1, 'pack': 0, 'rider': 0, 'human': 1,
    }


def test_a_root_with_no_holder_reads_held_not_written(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1), _task(2, status='blocked')], dependencies=[(2, 1)])

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']

    assert series['held']['state'] == NOT_WRITTEN
    assert series['promotions']['state'] == NOT_WRITTEN


def test_holds_with_no_promotion_read_promotions_not_written(tmp_path, capsys):
    root = _make_root(
        tmp_path,
        tasks=[_task(HOLDER, metadata=_holder()), _task(101, metadata=_hold(HOLDER, INSIDE))],
        dependencies=[(101, HOLDER)],
    )

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']

    assert series['held']['state'] == MEASURED
    assert series['held']['figures'] == {
        'held_now': 1, 'held_now_pending': 1, 'baseline_backfill_held': None, 'newly_held': 1, 'undecodable': 0,
    }
    assert series['promotions']['state'] == NOT_WRITTEN


def test_holds_and_promotions_only_before_the_window_are_a_measured_zero(tmp_path, capsys):
    root = _every_producer_wrote_before_the_window(tmp_path)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']

    assert series['held']['figures'] == {
        'held_now': 0, 'held_now_pending': 0, 'baseline_backfill_held': None, 'newly_held': 0, 'undecodable': 0,
    }
    assert series['promotions']['figures']['in_window'] == dict.fromkeys(CAUSES, 0)
    assert series['promotions']['figures']['all_time'] == {**dict.fromkeys(CAUSES, 0), 'dependent': 1}


# --- the declared-scope confusion table (η) --------------------------------------------------

ROWS = [
    'narrow', 'moderate (3-5 files)', 'moderate (1-2 files, text >= 6000)', 'broad', 'undeclared', 'unstamped',
]


def _row(name: str, n: int = 0, le_20: int = 0, mid: int = 0, over: int = 0, unmeasured: int = 0,
         median: int | None = None) -> dict[str, object]:
    return {'row': name, 'n': n, 'le_20': le_20, 'from_21_to_300': mid, 'over_300': over,
            'unmeasured': unmeasured, 'median_nontest_lines': median}


OUTCOMES = [
    _outcome(INSIDE, 'narrow', files_at_stamp=1, lines_nontest=5),
    _outcome(INSIDE, 'narrow', files_at_stamp=2, lines_nontest=20),
    _outcome(INSIDE, 'narrow', files_at_stamp=1, lines_nontest=21),
    _outcome(INSIDE, 'narrow', files_at_stamp=2, lines_nontest=400),
    _outcome(INSIDE, 'moderate', files_at_stamp=4, lines_nontest=150),
    _outcome(INSIDE, 'moderate', files_at_stamp=2, lines_nontest=700),
    _outcome(INSIDE, 'broad', files_at_stamp=8, lines_nontest=301),
    _outcome(INSIDE, 'broad', files_at_stamp=9, lines_nontest=None),
    _outcome(INSIDE, 'undeclared', files_at_stamp=0, lines_nontest=13),
    _outcome(INSIDE, None, files_at_stamp=None, lines_nontest=50),
    _outcome(BEFORE, 'narrow', files_at_stamp=1, lines_nontest=5),
]


OUTCOME_ROWS = [
    _row('narrow', n=4, le_20=2, mid=1, over=1, median=20),
    _row('moderate (3-5 files)', n=1, mid=1, median=150),
    _row('moderate (1-2 files, text >= 6000)', n=1, over=1, median=700),
    _row('broad', n=2, over=1, unmeasured=1, median=301),
    _row('undeclared', n=1, le_20=1, median=13),
    _row('unstamped', n=1, mid=1, median=50),
]
"""The table OUTCOMES measures."""


def test_the_confusion_table_buckets_non_test_lines_per_declared_band(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)], events=OUTCOMES)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['confusion']

    assert series['state'] == MEASURED
    assert series['figures'] == {'rows': OUTCOME_ROWS, 'unrecognised_band': 0}


def test_an_outcome_with_a_band_outside_the_vocabulary_is_counted_outside_every_row(tmp_path, capsys):
    events = [*OUTCOMES, _outcome(INSIDE, 'enormous', files_at_stamp=40, lines_nontest=5000)]
    root = _make_root(tmp_path, tasks=[_task(1)], events=events)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['confusion']

    assert series['figures'] == {'rows': OUTCOME_ROWS, 'unrecognised_band': 1}


def test_the_confusion_table_renders_one_markdown_row_per_population(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)], events=OUTCOMES)

    section = _section(_text(capsys, [root], tmp_path / 'combine_audit.jsonl'), 'proj', 'Declared-scope')

    (table,) = _tables(section)
    assert [next(iter(row.values())) for row in table] == ROWS


def test_outcomes_only_before_the_window_are_a_measured_zero(tmp_path, capsys):
    root = _every_producer_wrote_before_the_window(tmp_path)

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['confusion']

    assert series['state'] == MEASURED
    assert series['figures'] == {'rows': [_row(name) for name in ROWS], 'unrecognised_band': 0}


def test_a_runs_db_with_no_outcome_event_reads_the_table_not_written(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)], events=[_finalized('1', INSIDE)])

    series = _project(_report(capsys, [root], tmp_path / 'combine_audit.jsonl'), root)['series']['confusion']

    assert series['state'] == NOT_WRITTEN
    assert series['figures'] is None


# --- the curator-fold series (γ, δ) ------------------------------------------------------------

FOLD_ROWS: list[Mapping[str, object] | str] = [
    # Legacy rows, written before the item fields existed: excluded everywhere.
    _audit_row(INSIDE, before=None),
    _audit_row(INSIDE, before=None, refused_reason='target_not_pending'),
    # Another project's rows: excluded.
    _audit_row(INSIDE, project_id='other', before=1, after=5),
    _audit_row(INSIDE, project_id='other', batch_internal=True, action='drop', before=1, after=1),
    # This project, in the window.
    _audit_row(INSIDE, before=1, after=3),
    _audit_row(INSIDE, before=2, after=3),
    _audit_row(INSIDE, before=2, after=2, refused_reason='target_not_pending'),
    _audit_row(INSIDE, batch_internal=True, before=1, after=2),
    _audit_row(INSIDE, batch_internal=True, before=0, after=1),
    _audit_row(INSIDE, batch_internal=True, action='drop', before=2, after=2),
    # This project, before --since: excluded from the window's figures.
    _audit_row(BEFORE, before=1, after=4),
    # Undecodable lines: not JSON, not an object, and an object with no ts.
    'not json{',
    '[1, 2]',
    json.dumps({'project_id': 'proj', 'items_before': []}),
]


def test_the_fold_series_count_combines_refusals_and_within_batch_folds_in_the_window(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])
    audit = _write_audit(tmp_path / 'combine_audit.jsonl', FOLD_ROWS)

    series = _project(_report(capsys, [root], audit), root)['series']

    assert series['combines']['state'] == MEASURED
    assert series['combines']['figures'] == {
        'applied_combines': 4,
        'refused_combines': 1,
        'items_folded': 5,
        'undecodable_lines': 3,
    }
    assert series['batch_folds']['state'] == MEASURED
    assert series['batch_folds']['figures'] == {'within_batch_combines': 2, 'within_batch_drops': 1}


def test_folds_only_before_the_window_are_a_measured_zero(tmp_path, capsys):
    root = _every_producer_wrote_before_the_window(tmp_path)
    audit = _write_audit(tmp_path / 'combine_audit.jsonl', [
        _audit_row(BEFORE),
        _audit_row(BEFORE, batch_internal=True),
    ])

    series = _project(_report(capsys, [root], audit), root)['series']

    assert series['combines']['figures'] == {
        'applied_combines': 0, 'refused_combines': 0, 'items_folded': 0, 'undecodable_lines': 0,
    }
    assert series['batch_folds']['figures'] == {'within_batch_combines': 0, 'within_batch_drops': 0}


def test_an_absent_combine_audit_reads_both_fold_series_not_written(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])

    series = _project(_report(capsys, [root], tmp_path / 'absent' / 'combine_audit.jsonl'), root)['series']

    assert series['combines']['state'] == NOT_WRITTEN
    assert series['batch_folds']['state'] == NOT_WRITTEN
    assert not (tmp_path / 'absent').exists()


def test_item_fields_with_no_batch_internal_row_read_within_batch_not_written(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])
    audit = _write_audit(tmp_path / 'combine_audit.jsonl', [
        _audit_row(INSIDE, before=None),
        _audit_row(INSIDE, before=1, after=2),
        _audit_row(INSIDE, project_id='other', batch_internal=True),
    ])

    series = _project(_report(capsys, [root], audit), root)['series']

    assert series['combines']['state'] == MEASURED
    assert series['combines']['figures']['applied_combines'] == 1
    assert series['batch_folds']['state'] == NOT_WRITTEN
