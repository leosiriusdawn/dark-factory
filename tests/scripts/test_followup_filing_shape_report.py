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


def test_the_default_window_is_the_14_days_ending_now(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])
    before = datetime.now(UTC)

    report = _report(capsys, [root], tmp_path / 'combine_audit.jsonl', '--days', '14')
    default = _report(capsys, [root], tmp_path / 'combine_audit.jsonl', '--until', _iso(datetime.now(UTC)))

    for echoed in (report, default):
        since, until = datetime.fromisoformat(echoed['since']), datetime.fromisoformat(echoed['until'])
        assert until.utcoffset() is not None
        assert until - since == timedelta(days=14)
        assert before <= until <= datetime.now(UTC)


def test_the_window_with_no_flags_at_all_is_the_14_days_ending_now(tmp_path, capsys):
    root = _make_root(tmp_path, tasks=[_task(1)])
    before = datetime.now(UTC)

    code = followup_filing_shape_report.main([
        '--project-root', str(root), '--combine-audit', str(tmp_path / 'combine_audit.jsonl'), '--json',
    ])
    out = capsys.readouterr().out

    assert code == 0, out
    report = json.loads(out)
    since, until = datetime.fromisoformat(report['since']), datetime.fromisoformat(report['until'])
    assert until - since == timedelta(days=14)
    assert before <= until <= datetime.now(UTC)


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
