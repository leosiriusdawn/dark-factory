"""scripts/merge_evidence_readout.py over events dbs written by the merge lane's own producers.

The readout is loaded by path and driven through ``main``; every figure it
prints is checked against the rows the scene wrote.
"""

from __future__ import annotations

import asyncio
import bisect
import dataclasses
import sqlite3
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    deep_scene,
    first_call,
    first_verdict,
    red_with,
    running,
    task_request,
)
from _known_red_fakes import ByShaRunner
from _known_red_lane_scene import scenario_18, scenario_23
from _known_red_leak_rig import T as LEAK_T
from _known_red_leak_rig import W as LEAK_W
from _known_red_leak_rig import red_from, rig_of
from _merge_lane_fakes import (
    TreeKeyedRemote,
    TreeKeyedVerifier,
    TreeScanRunner,
    branch_merge_request,
    passes,
    pinned_batch_size,
)
from _scan_scene import T, absent_on_root, fails_where, red_on, scan_on, scan_runner, scanning
from _scripts_loader import load_script

from orchestrator.event_store import EventStore, EventType
from orchestrator.known_red_wire import CoveredCheck, covered_checks_field
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.lineage import DeathCause, NotJudgedReason
from orchestrator.merge_lane.lineage_shadow import (
    BaseChoiceDifference,
    CascadeDifference,
    Chooser,
    DeathDifference,
    DependentRecord,
    FailedFinding,
    LaunchDifference,
    NotJudgedFinding,
    ShadowBody,
    ShadowFinding,
    ShadowRow,
    ShadowSite,
    merge_lineage_shadow_data,
)
from orchestrator.merge_lane.observation import (
    ChainBuild,
    read_merge_observation,
    skipped_facts,
    write_merge_observation,
)
from orchestrator.merge_lane.verify_cancellation import (
    VerifyCancel,
    VerifyCancelCause,
    VerifyDurationWindow,
    merge_verify_cancelled_data,
)

readout = load_script('merge_evidence_readout.py', '_merge_evidence_readout_under_test')
mlt = load_script('merge_lane_throughput.py', '_merge_lane_throughput_beside_the_readout')

pytestmark = [pytest.mark.medium]

Row = dict[str, Any]

NO_ROWS_KIND_BY_SECTION = {
    'verifies per landing by day': 'merge_observation',
    'batch sizes': 'merge_observation',
    'red batches': 'red merge_observation',
    'seconds per scanned tree': 'merge_scan',
    'scan queue waits': 'merge_scan',
    'time in scan': 'scan_begun',
    'scans that settled nothing': 'merge_scan',
    'absent on root, present on base': 'merge_scan',
    'rates': 'rule_plan',
    'predicted pass against verdict': 'rule_plan',
    'culprits returned unchanged and passed': 'merge_scan',
    'cleared members later named culprit': 'cleared',
    "verify time a cascade cancelled, by the cancelled batch's own size": 'merge_verify_cancelled',
    'builds cut short': 'chain_build',
    'queue depth by day': 'merge_heartbeat',
    'queued to first verify, by day of landing': 'merge_finalized',
    'queued to landed, by day of landing': 'merge_finalized',
    'requests available and taken at dispatch': 'chain_depth_reason merge_verify',
    'follow-up verifies of red batches that took the fallback': 'red merge_observation',
    'verify seconds by ending': 'timed merge_verify',
    'verify seconds by host': 'timed merge_verify',
    'verifies that passed over a known red': 'over_known_red merge_verify',
    'known-red releases, by source and by release count': 'merge_main_red_release',
    'leaks by class': 'classified merge_schedule_leak',
    'landed requests named as a causing landing': 'cause_task_id merge_schedule_leak',
}

#: The batch evidence's sections that open with their counting rule.
COUNTED_SECTIONS = frozenset({
    'queued to first verify, by day of landing',
    'queued to landed, by day of landing',
    'requests available and taken at dispatch',
    'follow-up verifies of red batches that took the fallback',
    'verify seconds by ending',
    'verify seconds by host',
})

#: The lineage shadow's sections (task 13293), after the batch evidence's; each opens with its counting rule.
LINEAGE_SECTIONS = (
    'lineage shadow rows by week',
    'base choices that differ from the lineage tip',
    'verify seconds run after a base died, by cause',
    'non-dependent verify seconds a cascade cancelled or threw away',
    'launches on a lineage-dead base',
    'not judged',
)

SECTION_PREFIX = '-- '
SKIPPED_PREFIX = 'rows skipped, undecodable: '
COUNTING_PREFIX = '  counting: '


def sections(out: str) -> dict[str, list[str]]:
    """Each ``-- <title>`` section of the report, in order, with the lines under it."""
    found: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in out.splitlines():
        if line.startswith(SECTION_PREFIX):
            current = found.setdefault(line.removeprefix(SECTION_PREFIX), [])
        elif current is not None:
            current.append(line)
    return found


def header(out: str) -> list[str]:
    """The report's lines above its first section."""
    lines = out.splitlines()
    first = next(i for i, line in enumerate(lines) if line.startswith(SECTION_PREFIX))
    return lines[:first]


def no_rows_line(kind: str) -> str:
    return f'  no {kind} rows yet'


def counted(lines: list[str]) -> list[str]:
    """A section's lines under its counting rule, which must open it."""
    assert lines and lines[0].startswith(COUNTING_PREFIX), lines
    return lines[1:]


def assert_no_rows_report(out: str) -> None:
    """Every section of *out* prints its no-rows line, under its counting rule where it has one."""
    found = sections(out)
    assert list(found) == [*NO_ROWS_KIND_BY_SECTION, *LINEAGE_SECTIONS]
    assert {
        title: counted(found[title]) if title in COUNTED_SECTIONS else found[title] for title in NO_ROWS_KIND_BY_SECTION
    } == {title: [no_rows_line(kind)] for title, kind in NO_ROWS_KIND_BY_SECTION.items()}
    assert {title: counted(found[title]) for title in LINEAGE_SECTIONS} == {
        title: [no_rows_line('merge_lineage_shadow')] for title in LINEAGE_SECTIONS
    }


def run_readout(
    db: Path, capsys: pytest.CaptureFixture[str], *, window: str = '7d', now: datetime | None = None,
) -> str:
    code = readout.main(
        ['--db', str(db), '--project-root', str(db.parent), '--window', window], now=now or datetime.now(UTC),
    )
    captured = capsys.readouterr()
    assert code == 0, captured.err
    return captured.out


def empty_events_db(tmp_path: Path) -> Path:
    path = tmp_path / 'events.db'
    EventStore(path, run_id='empty')
    return path


def ro_count(db: Path) -> int:
    with closing(sqlite3.connect(f'file:{db}?mode=ro', uri=True)) as conn:
        return conn.execute('SELECT count(*) FROM events').fetchone()[0]


def last_row_at(db: Path) -> datetime:
    with closing(sqlite3.connect(f'file:{db}?mode=ro', uri=True)) as conn:
        return datetime.fromisoformat(conn.execute('SELECT max(timestamp) FROM events').fetchone()[0])


async def scene_rows(db: Path, event_type: EventType, now: datetime, days: int = 1) -> list[Row]:
    """The *event_type* rows of the readout's window, read as merge_lane_throughput reads them.

    The read blocks on sqlite, so it runs off the event loop, where the shared read model refuses it (INV-8).
    """
    def read() -> list[Row]:
        with closing(sqlite3.connect(f'file:{db}?mode=ro', uri=True)) as conn:
            return mlt.load_events(conn, event_type.value, now - timedelta(days=days), now)

    return await asyncio.to_thread(read)


def stamp(row: Row) -> datetime:
    return datetime.fromisoformat(row['timestamp']).astimezone(UTC)


def day_of(row: Row) -> str:
    return stamp(row).date().isoformat()


def per_day(rows: list[Row], keep: Callable[[dict[str, Any]], bool] = lambda data: True) -> Counter[str]:
    return Counter(day_of(row) for row in rows if keep(row['data']))


def rows_by_day(rows: list[Row]) -> dict[str, list[Row]]:
    days: dict[str, list[Row]] = defaultdict(list)
    for row in rows:
        days[day_of(row)].append(row)
    return days


class TestNoRows:
    def test_every_section_prints_its_no_rows_line_and_no_figure(self, tmp_path, capsys):
        out = run_readout(empty_events_db(tmp_path), capsys)

        assert_no_rows_report(out)

    def test_the_header_names_the_window_and_the_db(self, tmp_path, capsys):
        db = empty_events_db(tmp_path)
        now = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)

        lines = header(run_readout(db, capsys, now=now))

        assert lines[0] == (
            f'merge evidence readout: window {(now - timedelta(days=7)).isoformat()} .. {now.isoformat()}, '
            f'runs.db {db.resolve()}'
        )
        assert f'{SKIPPED_PREFIX}none' in lines


class TestRim:
    def test_a_missing_db_exits_2_naming_it_and_is_not_created(self, tmp_path, capsys):
        absent = tmp_path / 'absent.db'

        code = readout.main(
            ['--db', str(absent), '--project-root', str(tmp_path), '--window', '7d'], now=datetime.now(UTC),
        )

        assert code == 2
        assert str(absent.resolve()) in capsys.readouterr().err
        assert not absent.exists()

    @pytest.mark.parametrize('window', ['7x', '0d', '2026-12-14..2026-12-01'])
    def test_a_malformed_window_exits_2(self, tmp_path, capsys, window):
        code = readout.main(
            ['--db', str(empty_events_db(tmp_path)), '--project-root', str(tmp_path), '--window', window],
            now=datetime.now(UTC),
        )

        assert code == 2
        assert window in capsys.readouterr().err

    def test_a_run_leaves_the_db_as_it_was(self, tmp_path, capsys):
        db = empty_events_db(tmp_path)
        EventStore(db, run_id='rim').emit(EventType.merge_heartbeat, data={'depth': 2})
        before = db.read_bytes()

        run_readout(db, capsys)

        assert db.read_bytes() == before
        assert ro_count(db) == 1

    def test_an_undecodable_row_is_counted_per_type_and_the_other_sections_still_print(self, tmp_path, capsys):
        """The malformed rows are the decoders' input, not a seeded figure.

        No lane producer writes a row its decoder rejects, so each one is
        written with the store's emit: a merge_observation with no facts and a
        merge_verify_cancelled with an unknown cause.
        """
        db = empty_events_db(tmp_path)
        store = EventStore(db, run_id='rim')
        store.emit(EventType.merge_observation, task_id='t1', data={'observation_id': 'obs-1'})
        store.emit(EventType.merge_verify_cancelled, task_id='t1', data={'cause': 'no_such_cause'})
        store.emit(EventType.merge_verify_cancelled, task_id='t1', data={'cause': 'no_such_cause'})

        out = run_readout(db, capsys)

        assert f'{SKIPPED_PREFIX}merge_observation 1, merge_verify_cancelled 2' in header(out)
        assert_no_rows_report(out)

    def test_an_undecodable_known_red_row_is_counted_per_type_and_the_other_sections_still_print(
        self, tmp_path, capsys,
    ):
        """An over_known_red with no overflow, a release from an unknown source, a leak of an unknown class.

        Beside them one verify passed over two known reds, of which its row listed one.
        """
        db = empty_events_db(tmp_path)
        store = EventStore(db, run_id='rim')
        passed_over = [CoveredCheck(None, f'tests/test_{n}.py::test_{n}', f'tests/test_{n}.py') for n in 'ab']
        store.emit(EventType.merge_verify, task_id='t1', data={
            'passed': True, 'over_known_red': covered_checks_field(passed_over, cap=1),
        })
        store.emit(EventType.merge_verify, task_id='t2', data={'passed': True, 'over_known_red': {'checks': []}})
        store.emit(EventType.merge_main_red_release, task_id='t1', data={'source': 'NO_SUCH_SOURCE', 'release_count': 1})
        store.emit(EventType.merge_schedule_leak, task_id='t1', data={
            'transition': 'classified', 'leak_class': 'NO_SUCH_CLASS', 'cause_task_id': None,
        })

        out = run_readout(db, capsys)

        assert f'{SKIPPED_PREFIX}merge_main_red_release 1, merge_schedule_leak 1, merge_verify 1' in header(out)
        report = sections(out)
        assert report['verifies that passed over a known red'] == [
            '  verifies 1', '    tests/test_a.py::test_a: 1', '    not listed: 1',
        ]
        for title in (
            'known-red releases, by source and by release count', 'leaks by class',
            'landed requests named as a causing landing',
        ):
            assert report[title] == [no_rows_line(NO_ROWS_KIND_BY_SECTION[title])]

    def test_a_row_whose_timestamp_does_not_parse_is_a_read_fault_naming_the_row(self, tmp_path, capsys):
        """The row is the writer's; its stored timestamp is garbled after the write, within the window's bounds.

        No producer writes such a row, so the read model names it rather than skipping it.
        """
        db = empty_events_db(tmp_path)
        cancel = VerifyCancel(VerifyCancelCause.SHUTDOWN, started_at=0.0, host='local')
        row_id = EventStore(db, run_id='rim').emit(
            EventType.merge_verify_cancelled, task_id='t1',
            data=merge_verify_cancelled_data(cancel, now=30.0, window=VerifyDurationWindow(maxlen=8)),
        )
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute('UPDATE events SET timestamp=? WHERE id=?', ('2026-12-14T12:00:00+00:00 garbled', row_id))

        code = readout.main(
            ['--db', str(db), '--project-root', str(tmp_path), '--window', '7d'],
            now=datetime(2026, 12, 14, 13, 0, tzinfo=UTC),
        )

        err = capsys.readouterr().err
        assert code == 2
        assert str(db.resolve()) in err
        assert f'events row {row_id}' in err
        assert 'Traceback' not in err


def own_count(observation: dict[str, Any]) -> int:
    return sum(1 for member in observation['tree']['members'] if member['own'])


def per_landing(verifies: int, landings: int) -> str:
    return f'{verifies / landings:.2f}' if landings else '-'


def landing_waits(queued: list[Row], verifies: list[Row], finalized: list[Row]) -> list[tuple[str, float, float]]:
    """Each landing's UTC day, and its minutes from its first queue row to its first verify's start and to the landing."""
    def minutes_from_queued(request_id: str, until: datetime) -> float:
        first = min(stamp(row) for row in queued if row['data']['request_id'] == request_id)
        return (until - first).total_seconds() / 60

    def first_verify_start(request_id: str) -> datetime:
        return min(
            stamp(row) - timedelta(milliseconds=row['data']['duration_ms'])
            for row in verifies if request_id in row['data']['chain_request_ids']
        )

    landed = [(row, row['data']['request_id']) for row in finalized if row['data']['state'] == 'done']
    return [
        (day_of(row), minutes_from_queued(rid, first_verify_start(rid)), minutes_from_queued(rid, stamp(row)))
        for row, rid in landed
    ]


def by_day(waits: list[tuple[str, float, float]]) -> list[tuple[str, list[tuple[float, float]]]]:
    days: dict[str, list[tuple[float, float]]] = defaultdict(list)
    for day, first, landed in waits:
        days[day].append((first, landed))
    return sorted(days.items())


def minutes_line(values: Iterable[float]) -> str:
    return readout.series_line(list(values), 'min').strip()


@pytest.mark.asyncio
class TestAScannedRedBatch:
    """A batch S, B1, B2, B3 is red on T through B2; the scan convicts B2 and the cleared members land."""

    async def test_the_scan_and_queue_figures_are_the_scene_rows(self, tmp_path, capsys):
        scene = deep_scene(tmp_path)
        requests = [await task_request(scene, name) for name in ('S', 'B1', 'B2', 'B3')]
        verifier = TreeKeyedVerifier(red_on(T, 'B2'))
        async with scanning(scene, verifier, scan_runner(scene, 'B2')) as run:
            await run.submit(scene.events('intake'), *requests)
            statuses = [(await run.run.outcome(request)).status for request in requests]
        assert statuses == ['done', 'done', 'blocked', 'done']

        db = scene.events_db
        now = last_row_at(db) + timedelta(minutes=1)
        out = sections(await asyncio.to_thread(run_readout, db, capsys, window='1d', now=now))

        observations = await scene_rows(db, EventType.merge_observation, now)
        changes = await scene_rows(db, EventType.merge_batch_state, now)
        (scan,) = await scene_rows(db, EventType.merge_scan, now)

        verifies = per_day(observations, lambda data: data['facts']['no_evidence'] != 'skipped')
        finalized_rows = await scene_rows(db, EventType.merge_finalized, now)
        landings = per_day(finalized_rows, lambda data: data['state'] == 'done')
        assert sum(verifies.values()) >= 2
        assert sum(landings.values()) == 3
        assert out['verifies per landing by day'] == [
            f'  {day}  verifies {verifies[day]}  landings {landings[day]}  '
            f'per landing {per_landing(verifies[day], landings[day])}'
            for day in sorted(per_day(observations) | landings)
        ]

        sizes = Counter(own_count(row['data']) for row in observations)
        assert sizes[4] == 1
        assert out['batch sizes'] == [f'  {size} own members: {count}' for size, count in sorted(sizes.items())]

        assert out['red batches'] == [
            '  by scan outcome:', '    attributed: 1',
            '  by blocker:', '    none (scannable): 1',
        ]

        trees = scan['data']['trees']
        assert [tree['secs'] for tree in trees] == [1.0] * 6
        assert out['seconds per scanned tree'] == ['  n 6  p50 1.0s  p90 1.0s  max 1.0s']
        assert out['scan queue waits'] == [readout.series_line([scan['data']['waited_secs']], 's')]

        (begun,) = [row for row in changes if row['data']['change'] == 'scan_begun']
        (ended,) = [row for row in changes if row['data']['change'] in ('scan_applied', 'scan_abandoned')]
        in_scan = (datetime.fromisoformat(ended['timestamp']) - datetime.fromisoformat(begun['timestamp'])).total_seconds()
        assert out['time in scan'] == [readout.series_line([in_scan], 's'), '  open: 0']

        assert out['scans that settled nothing'] == ['  0 of 1 scans']
        assert out['absent on root, present on base'] == ['  0 of 1 scans had a base tree']

        heartbeats = await scene_rows(db, EventType.merge_heartbeat, now)
        assert heartbeats, 'the lane wrote no merge_heartbeat row while requests were in its pipeline'
        assert out['queue depth by day'] == [
            f'  {day}  {readout.figures(mlt.compute_queue_depth(rows), "")}'
            for day, rows in sorted(rows_by_day(heartbeats).items())
        ]

        queued, verify_rows = [
            await scene_rows(db, event_type, now) for event_type in (EventType.merge_queued, EventType.merge_verify)
        ]
        waits = landing_waits(queued, verify_rows, finalized_rows)
        assert len(waits) == 3
        assert counted(out['queued to first verify, by day of landing']) == [
            *(f'  {day}  {minutes_line(first for first, _landed in of_day)}' for day, of_day in by_day(waits)),
            f'  overall  {minutes_line(first for _day, first, _landed in waits)}',
        ]
        assert counted(out['queued to landed, by day of landing']) == [
            *(f'  {day}  {minutes_line(landed for _first, landed in of_day)}' for day, of_day in by_day(waits)),
            f'  overall  {minutes_line(landed for _day, _first, landed in waits)}',
        ]

    async def test_a_window_that_cuts_the_red_batch_from_its_scan_leaves_each_half_unjoined(self, tmp_path, capsys):
        """Ending at the red verdict, the batch has no route yet; starting after it, the culprit has no tree to read a tip from."""
        scene = deep_scene(tmp_path)
        requests = [await task_request(scene, name) for name in ('S', 'B1', 'B2', 'B3')]
        async with scanning(scene, TreeKeyedVerifier(red_on(T, 'B2')), scan_runner(scene, 'B2')) as run:
            run.put(*requests)
            for request in requests:
                await run.run.outcome(request)
        db = scene.events_db
        now = last_row_at(db) + timedelta(minutes=1)
        (red,) = [
            row for row in await scene_rows(db, EventType.merge_observation, now)
            if row['data']['facts']['evidence'] == 'red' and own_count(row['data']) == 4
        ]
        cut = datetime.fromisoformat(red['timestamp']) + timedelta(microseconds=1)

        until_the_verdict = sections(await asyncio.to_thread(
            run_readout, db, capsys, window=f'{(now - timedelta(days=1)).isoformat()}..{cut.isoformat()}', now=now,
        ))
        after_the_verdict = sections(await asyncio.to_thread(
            run_readout, db, capsys, window=f'{cut.isoformat()}..{now.isoformat()}', now=now,
        ))

        assert until_the_verdict['red batches'] == [
            '  by scan outcome:', '    no route recorded: 1',
            '  by blocker:', '    none (scannable): 1',
        ]
        assert after_the_verdict['culprits returned unchanged and passed'] == [
            '  0 of 1 culprits', '  untracked, no tip or no observation tree: 1',
        ]


class TestFigures:
    def test_a_series_prints_its_count_median_90th_percentile_and_max_in_that_order(self):
        assert readout.series_line([1.0, 2.0, 4.0, 10.0], 's') == '  n 4  p50 3.0s  p90 8.2s  max 10.0s'

    def test_an_empty_series_prints_its_zero_count_alone(self):
        assert readout.series_line([], 'min') == '  n 0'


class TestBatchSizes:
    def test_a_verdict_whose_tree_was_not_recorded_is_counted_apart(self, tmp_path, capsys):
        """A verdict whose entry held no tested tree, as every row written before trees were recorded.

        No lane scene dispatches a verify whose entry has no tree, so the row
        is written through the writer, write_merge_observation, with tree None:
        it is the decoder's input, not a seeded figure.
        """
        db = empty_events_db(tmp_path)
        write_merge_observation(
            EventStore(db, run_id='no-tree'), task_id='t1', request_id='mr-1', merge_commit='m' * 40, tree=None,
            facts=skipped_facts(host='local'), rule_plan=None,
            chain_build=ChainBuild(reserved=1, built=1, truncated_reason=None),
        )

        out = sections(run_readout(db, capsys))

        assert out['batch sizes'] == ['  tree not recorded: 1']


def re_date(db: Path, event_type: EventType, by: timedelta) -> list[str]:
    """Move every *event_type* row of *db* by *by*; the moved rows' new timestamps."""
    with closing(sqlite3.connect(db)) as conn, conn:
        stored = conn.execute('SELECT id, timestamp FROM events WHERE event_type=?', (event_type.value,)).fetchall()
        moved = [(row_id, (datetime.fromisoformat(at) + by).isoformat()) for row_id, at in stored]
        conn.executemany('UPDATE events SET timestamp=? WHERE id=?', [(at, row_id) for row_id, at in moved])
    return [at for _row_id, at in moved]


@pytest.mark.asyncio
class TestVerifiesPerLanding:
    async def test_a_day_with_landings_and_no_verdict_row_says_so_rather_than_printing_a_zero(self, tmp_path, capsys):
        """A day before the merge_observation producer deployed keeps its landings and prints no verify count.

        A scene runs inside one UTC day, so its merge_finalized rows are moved
        back one day: the one producer row this file edits.
        """
        scene = deep_scene(tmp_path, chain_cap=2)
        requests = [await task_request(scene, name) for name in ('A1', 'A2')]
        async with running(scene, TreeKeyedVerifier(lambda files: passes().result)) as run:
            await run.submit(scene.events('intake'), *requests)
            statuses = [(await run.run.outcome(request)).status for request in requests]
        assert statuses == ['done', 'done']
        db = scene.events_db
        moved_back = re_date(db, EventType.merge_finalized, timedelta(days=-1))
        now = last_row_at(db) + timedelta(minutes=1)

        out = sections(await asyncio.to_thread(run_readout, db, capsys, window='2d', now=now))

        observations = await scene_rows(db, EventType.merge_observation, now, days=2)
        (verdict_day,) = {day_of(row) for row in observations}
        (landing_day,) = {datetime.fromisoformat(at).date().isoformat() for at in moved_back}
        assert out['verifies per landing by day'] == [
            f'  {landing_day}  no merge_observation rows  landings 2',
            f'  {verdict_day}  verifies {len(observations)}  landings 0  per landing -',
        ]


SCAN_SECTIONS = (
    'seconds per scanned tree', 'scan queue waits', 'scans that settled nothing',
    'absent on root, present on base', 'culprits returned unchanged and passed',
)


async def readout_of_scene(scene: Any, capsys: pytest.CaptureFixture[str]) -> dict[str, list[str]]:
    """The readout's sections over *scene*'s events db, for the day up to a minute after its last row."""
    now = last_row_at(scene.events_db) + timedelta(minutes=1)
    return sections(await asyncio.to_thread(run_readout, scene.events_db, capsys, window='1d', now=now))


@pytest.mark.asyncio
class TestBatchesThatSettleNothing:
    async def test_with_scanning_off_a_red_batch_is_counted_on_its_fallback(self, tmp_path, capsys):
        scene = deep_scene(tmp_path)
        requests = [await task_request(scene, name) for name in ('S', 'B1', 'B2')]
        verifier = TreeKeyedVerifier(red_on(T, 'B2'))
        off = pinned_batch_size(3, scan='off')
        async with scanning(scene, verifier, scan_runner(scene, 'B2'), merge_evidence=off) as run:
            run.put(*requests)
            statuses = [(await run.run.outcome(request)).status for request in requests]
        assert statuses == ['done', 'done', 'blocked']

        out = await readout_of_scene(scene, capsys)

        assert out['red batches'] == [
            '  by scan outcome:', '    fallback: unscannable: 1',
            '  by blocker:', '    none (scannable): 1',
        ]
        for title in SCAN_SECTIONS:
            assert out[title] == [no_rows_line('merge_scan')], title

    async def test_a_scan_whose_runner_dies_is_counted_abandoned_with_its_reason(self, tmp_path, capsys):
        scene = deep_scene(tmp_path)
        requests = [await task_request(scene, name) for name in ('S', 'B1', 'B2', 'B3')]
        runner = scan_runner(scene, 'B2')
        runner.die = RuntimeError('scan worktree exploded')
        async with scanning(scene, TreeKeyedVerifier(red_on(T, 'B2')), runner) as run:
            run.put(*requests)
            statuses = [(await run.run.outcome(request)).status for request in requests]
        assert statuses == ['done', 'done', 'blocked', 'done']

        out = await readout_of_scene(scene, capsys)

        assert out['red batches'] == [
            '  by scan outcome:', '    abandoned (died): 1',
            '  by blocker:', '    none (scannable): 1',
        ]
        assert out['scans that settled nothing'] == ['  1 of 1 scans', '  by outcome:', '    abandoned (died): 1']

    async def test_a_scan_where_nothing_reproduces_is_counted_by_its_verify_host(self, tmp_path, capsys):
        scene = deep_scene(tmp_path)
        requests = [await task_request(scene, name) for name in ('S', 'B1', 'B2', 'B3')]
        verifier = TreeKeyedVerifier(red_on(T, 'B2'))
        async with scanning(scene, verifier, scan_runner(scene)) as run:
            run.put(*requests)
            for request in requests:
                await run.run.outcome(request)

        out = await readout_of_scene(scene, capsys)

        now = last_row_at(scene.events_db) + timedelta(minutes=1)
        (scan,) = await scene_rows(scene.events_db, EventType.merge_scan, now)
        (scanned,) = [
            row['data'] for row in await scene_rows(scene.events_db, EventType.merge_observation, now)
            if row['data']['observation_id'] == scan['data']['observation_id']
        ]
        assert (scan['data']['verdict']['outcome'], scanned['facts']['host']) == ('not_reproduced', 'local')
        assert out['scans that settled nothing'] == [
            '  1 of 1 scans',
            '  by outcome:', '    not_reproduced: 1',
            '  not reproduced, by verify host:', '    local: 1',
        ]

    async def test_a_stacked_scan_lists_the_check_absent_on_its_root_and_present_on_its_base(self, tmp_path, capsys):
        """The head A1, A2 verifies on a remote, held, while B1, B2 is built on it and verifies red locally."""
        scene = deep_scene(tmp_path, chain_cap=2)
        requests = [await task_request(scene, name) for name in ('A1', 'A2', 'B1', 'B2')]
        verifier = TreeKeyedVerifier(red_on(T, 'B2'))
        head_entered, release_head = asyncio.Event(), asyncio.Event()
        remote = TreeKeyedRemote(
            'ahead-host', scene.config.project_root, verdict=red_on(T, 'B2'),
            hold=lambda files: {'A1.txt', 'A2.txt'} <= files and 'B1.txt' not in files,
            release=release_head, entered=head_entered,
        )
        runner = TreeScanRunner(absent_on_root('B2'), repo=scene.config.project_root)
        async with scanning(
            scene, verifier, runner, merge_evidence=scan_on(2), speculation_depth=2, remote_runners=[remote],
        ) as run:
            run.put(*requests)
            await run.run.reaches(head_entered, label="the head's verify held on the remote")
            await run.run.until(
                lambda: any('B2.txt' in files for _owner, files, _seen in verifier.calls),
                label='the stacked batch verified locally',
            )
            release_head.set()
            statuses = [(await run.run.outcome(request)).status for request in requests]
        assert statuses == ['done', 'done', 'done', 'blocked']

        out = await readout_of_scene(scene, capsys)

        now = last_row_at(scene.events_db) + timedelta(minutes=1)
        (scan,) = await scene_rows(scene.events_db, EventType.merge_scan, now)
        assert [tree['tree'] for tree in scan['data']['trees']][:3] == ['root', 'base', 'tip']
        assert out['absent on root, present on base'] == ['  1 of 1 scans had a base tree', f'    {T}: 1']


def tips_by_observation(rows: list[Row]) -> dict[str, dict[str, str | None]]:
    """Each observation's members' tips, by request id, keyed on the observation id."""
    return {
        row['data']['observation_id']: {member['request_id']: member['tip'] for member in row['data']['tree']['members']}
        for row in rows if row['data']['tree'] is not None
    }


async def cleared_pairs(scene_db: Path, now: datetime) -> set[tuple[str, str | None]]:
    """(request id, tip) of every cleared verdict of a merge_scan row and every 'cleared' change row."""
    tips = tips_by_observation(await scene_rows(scene_db, EventType.merge_observation, now))
    scanned = {
        (request_id, tips[row['data']['observation_id']][request_id])
        for row in await scene_rows(scene_db, EventType.merge_scan, now)
        for request_id, verdict in row['data']['verdict']['members'].items() if verdict == 'cleared'
    }
    changed = {
        (row['data']['request_id'], row['data']['tip'])
        for row in await scene_rows(scene_db, EventType.merge_batch_state, now) if row['data']['change'] == 'cleared'
    }
    return scanned | changed


@pytest.mark.asyncio
class TestCulpritsAndClearedLater:
    async def test_a_culprit_that_returns_unchanged_and_passes_is_counted_by_its_task(self, tmp_path, capsys):
        """B2 is convicted on the batch's red; its task submits the same branch tip again, which passes and lands."""
        scene = deep_scene(tmp_path)
        requests = {name: await task_request(scene, name) for name in ('S', 'B1', 'B2', 'B3')}
        red_once = first_call(lambda files: 'B2.txt' in files)
        verifier = TreeKeyedVerifier(lambda files: red_on(T, 'B2')(files) if red_once(files) else passes().result)
        async with scanning(scene, verifier, scan_runner(scene, 'B2')) as run:
            run.put(*requests.values())
            statuses = {name: (await run.run.outcome(request)).status for name, request in requests.items()}
            again = dataclasses.replace(
                requests['B2'], request_id=f'mr-{uuid.uuid4().hex[:8]}',
                result=asyncio.get_running_loop().create_future(),
            )
            run.put(again)
            returned = await run.run.outcome(again)
        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done'}
        assert returned.status == 'done'

        out = await readout_of_scene(scene, capsys)

        assert out['culprits returned unchanged and passed'] == ['  1 of 1 culprits: B2']
        now = last_row_at(scene.events_db) + timedelta(minutes=1)
        assert out['cleared members later named culprit'] == [
            f'  0 of {len(await cleared_pairs(scene.events_db, now))} cleared',
        ]

    async def test_a_cleared_member_later_named_culprit_at_the_same_tip_is_counted(self, tmp_path, capsys):
        """The first scan clears B1 and convicts B2; the batch B1 rides next is red, and its scan convicts B1."""
        scene = deep_scene(tmp_path)
        requests = {name: await task_request(scene, name) for name in ('S', 'B1', 'B2', 'B3')}
        verifier = TreeKeyedVerifier(first_verdict(red_on(T, 'B2')(frozenset({'B2.txt'})), red_on(T, 'B1')))
        runner = scan_runner(scene)
        runner.answer = lambda tree, files, checks: fails_where('B2' if len(runner.runs) == 1 else 'B1')(
            tree, files, checks,
        )
        async with scanning(scene, verifier, runner) as run:
            run.put(*requests.values())
            statuses = {name: (await run.run.outcome(request)).status for name, request in requests.items()}
        assert statuses == {'S': 'done', 'B1': 'blocked', 'B2': 'blocked', 'B3': 'done'}

        out = await readout_of_scene(scene, capsys)

        now = last_row_at(scene.events_db) + timedelta(minutes=1)
        cleared = await cleared_pairs(scene.events_db, now)
        assert requests['B1'].request_id in {request_id for request_id, _tip in cleared}
        assert out['cleared members later named culprit'] == [
            f'  1 of {len(cleared)} cleared: {requests["B1"].request_id}',
        ]
        assert out['culprits returned unchanged and passed'] == ['  0 of 2 culprits']


def predicted_pass_lines(observations: list[Row]) -> list[str]:
    """The ten bins and the plan-differs count, computed from the observation rows' own wire fields."""
    bins: list[list[tuple[float, bool]]] = [[] for _ in range(10)]
    differs = 0
    for row in observations:
        data = row['data']
        if data['rule_plan'] is None or data['facts']['evidence'] == 'none':
            continue
        planned = {member['request_id'] for member in data['rule_plan']['members']}
        if planned != {member['request_id'] for member in data['tree']['members'] if member['own']}:
            differs += 1
            continue
        chance = data['rule_plan']['pass_chance']
        bins[bisect.bisect_right([edge / 10 for edge in range(1, 10)], chance)].append(
            (chance, data['facts']['evidence'] == 'pass'),
        )
    lines = []
    for i, rows in enumerate(bins):
        label = f'[{i / 10:.1f}, {(i + 1) / 10:.1f}{"]" if i == 9 else ")"}'
        figures = (
            f'  mean predicted {sum(c for c, _ in rows) / len(rows):.2f}  '
            f'observed pass {sum(1 for _, passed in rows if passed) / len(rows):.2f}'
        ) if rows else ''
        lines.append(f'  {label}  n {len(rows)}{figures}')
    return [*lines, f'  plan differs from the verified batch: {differs}']


@pytest.mark.asyncio
class TestRulePlanFigures:
    async def test_the_rates_and_the_predicted_pass_bins_are_the_recorded_plans(self, tmp_path, capsys):
        """At the start rates the rule sizes each batch. A, B, C is cut short where C conflicts with B; D, E, F
        passes; G, H, I is red through H."""
        scene = deep_scene(tmp_path, chain_cap=6, merge_evidence=MergeEvidenceConfig(fit_rates=False))
        cut_short = [
            await task_request(scene, 'A'),
            await branch_merge_request(scene.git_ops, scene.config, 'B', filename='shared.txt'),
            await branch_merge_request(scene.git_ops, scene.config, 'C', filename='shared.txt'),
        ]
        passing = [await task_request(scene, name) for name in ('D', 'E', 'F')]
        red = [await task_request(scene, name) for name in ('G', 'H', 'I')]
        async with running(scene, TreeKeyedVerifier(red_with('H'))) as run:
            for wave in (cut_short, passing, red):
                run.put(*wave)
                for request in wave:
                    await run.run.outcome(request)

        out = await readout_of_scene(scene, capsys)

        now = last_row_at(scene.events_db) + timedelta(minutes=1)
        observations = await scene_rows(scene.events_db, EventType.merge_observation, now)
        planned = [row['data'] for row in observations if row['data']['rule_plan'] is not None]
        assert len(planned) >= 3
        newest_plan = read_merge_observation(planned[-1]).rule_plan
        assert newest_plan is not None
        rates = newest_plan.rates
        assert out['rates'] == [
            f'  defect_rate {rates.defect_rate:.3f} (n {rates.n.defect_rate})',
            f'  cleared_defect_rate {rates.cleared_defect_rate:.3f} (n {rates.n.cleared_defect_rate})',
            f'  unscannable_share {rates.unscannable_share:.3f} (n {rates.n.unscannable_share})',
            f'  scan_tree_cost {rates.scan_tree_cost:.3f} (n {rates.n.scan_tree_cost})',
            f'  from {len(planned)} plans',
        ]
        expected = predicted_pass_lines(observations)
        assert expected[-1] == '  plan differs from the verified batch: 1'
        assert sum(int(line.split('  n ')[1].split()[0]) for line in expected[:-1]) >= 2
        assert out['predicted pass against verdict'] == expected


def torn_down_lines(observations: list[Row], cancels: list[Row]) -> list[str]:
    """Per own-member count: cascade-cancelled seconds over verified plus cancelled seconds, from the rows' wire fields."""
    total: defaultdict[int, float] = defaultdict(float)
    torn: defaultdict[int, float] = defaultdict(float)
    verifies: Counter[int] = Counter()
    not_recorded = 0
    for row in observations:
        if row['data']['tree'] is not None:
            size = own_count(row['data'])
            total[size] += row['data']['facts']['duration_secs']
            verifies[size] += 1
    for row in cancels:
        data = row['data']
        if data.get('batch_size') is None:
            not_recorded += 1
        elif data['elapsed_ms'] is not None:
            total[data['batch_size']] += data['elapsed_ms'] / 1000
            verifies[data['batch_size']] += 1
            torn[data['batch_size']] += data['elapsed_ms'] / 1000 if data['cause'] == 'cascade' else 0.0
    lines = [
        f'  {size} own members: {torn[size]:.1f}s of {total[size]:.1f}s cancelled by a cascade '
        f'({f"{torn[size] / total[size]:.2f}" if total[size] else "-"}), n {verifies[size]}'
        for size in sorted(total)
    ]
    return lines + ([f'  size not recorded: {not_recorded}'] if not_recorded else [])


@pytest.mark.asyncio
class TestTornDownAndCutShort:
    async def test_a_cascade_tears_down_the_stacked_batch_and_its_seconds_count_by_its_size(self, tmp_path, capsys):
        """The head A1, A2 verifies held on a remote while B1, B2 verifies on it locally, held; the head is red."""
        scene = deep_scene(tmp_path, chain_cap=2)
        requests = {name: await task_request(scene, name) for name in ('A1', 'A2', 'B1', 'B2')}
        verifier = HoldingTreeVerifier(
            red_with('A2'), hold=lambda files: {'A1.txt', 'A2.txt', 'B1.txt', 'B2.txt'} <= files,
        )
        head_entered, release_head = asyncio.Event(), asyncio.Event()
        remote = TreeKeyedRemote(
            'ahead-host', scene.config.project_root, verdict=red_with('A2'),
            hold=lambda files: {'A1.txt', 'A2.txt'} <= files and 'B1.txt' not in files,
            release=release_head, entered=head_entered,
        )
        async with running(scene, verifier, speculation_depth=2, remote_runners=[remote]) as run:
            run.put(*requests.values())
            await run.run.reaches(head_entered, label="the head's verify held on the remote")
            await run.run.reaches(verifier.entered, label="the stacked batch's verify held locally")
            release_head.set()
            statuses = {name: (await run.run.outcome(request)).status for name, request in requests.items()}
        assert statuses == {'A1': 'done', 'A2': 'blocked', 'B1': 'done', 'B2': 'done'}

        out = await readout_of_scene(scene, capsys)

        now = last_row_at(scene.events_db) + timedelta(minutes=1)
        cancels = await scene_rows(scene.events_db, EventType.merge_verify_cancelled, now)
        assert ('cascade', 2) in [(row['data']['cause'], row['data']['batch_size']) for row in cancels]
        observations = await scene_rows(scene.events_db, EventType.merge_observation, now)
        assert out["verify time a cascade cancelled, by the cancelled batch's own size"] == torn_down_lines(observations, cancels)

    async def test_with_no_cancel_of_a_recorded_size_no_share_is_printed(self, tmp_path, capsys):
        """A batch of 2 passes; then the one cancel a parked gate's shutdown teardown writes.

        worker.py's parked-gate teardown builds its VerifyCancel directly, so its
        row records no batch size, as every row written before batch_size was
        recorded does. No lane scene reaches that teardown, so the row is written
        through the writer's own data function and the store's emit, as the
        worker's _emit_verify_cancelled does: it is the decoder's input, not a
        seeded figure.
        """
        scene = deep_scene(tmp_path, chain_cap=2)
        requests = [await task_request(scene, name) for name in ('A1', 'A2')]
        async with running(scene, TreeKeyedVerifier(lambda files: passes().result)) as run:
            run.put(*requests)
            statuses = [(await run.run.outcome(request)).status for request in requests]
        assert statuses == ['done', 'done']
        assert not await scene_rows(scene.events_db, EventType.merge_verify_cancelled, datetime.now(UTC) + timedelta(minutes=1))
        unsized = VerifyCancel(VerifyCancelCause.SHUTDOWN, started_at=0.0, host='local')
        scene.events('parked-gate').emit(
            EventType.merge_verify_cancelled, task_id=requests[0].task_id, phase='merge',
            data=merge_verify_cancelled_data(unsized, now=30.0, window=VerifyDurationWindow(maxlen=8)),
        )

        out = await readout_of_scene(scene, capsys)

        assert out['batch sizes'] == ['  2 own members: 1']
        assert out["verify time a cascade cancelled, by the cancelled batch's own size"] == [
            no_rows_line('sized merge_verify_cancelled'), '  size not recorded: 1',
        ]

    async def test_a_build_cut_short_by_a_conflict_is_counted_by_its_reason(self, tmp_path, capsys):
        """Three are reserved; B and C both add ``shared.txt``, so the third link conflicts with the second."""
        scene = deep_scene(tmp_path, chain_cap=3)
        requests = [
            await task_request(scene, 'A'),
            await branch_merge_request(scene.git_ops, scene.config, 'B', filename='shared.txt'),
            await branch_merge_request(scene.git_ops, scene.config, 'C', filename='shared.txt'),
        ]
        async with running(scene, TreeKeyedVerifier(lambda files: passes().result)) as run:
            run.put(*requests)
            for request in requests:
                await run.run.outcome(request)

        out = await readout_of_scene(scene, capsys)

        assert out['builds cut short'] == ['  1 of 1 chained builds cut short', '    conflict: 1']

    async def test_a_build_whose_first_link_conflicts_falls_back_with_no_reason_recorded(self, tmp_path, capsys):
        """Two are reserved and both add ``shared.txt``: the build merges no link and the owner verifies alone."""
        scene = deep_scene(tmp_path, chain_cap=2)
        requests = [
            await branch_merge_request(scene.git_ops, scene.config, name, filename='shared.txt') for name in ('A', 'B')
        ]
        async with running(scene, TreeKeyedVerifier(lambda files: passes().result)) as run:
            run.put(*requests)
            for request in requests:
                await run.run.outcome(request)

        out = await readout_of_scene(scene, capsys)

        now = last_row_at(scene.events_db) + timedelta(minutes=1)
        builds = [row['data']['chain_build'] for row in await scene_rows(scene.events_db, EventType.merge_observation, now)]
        assert {'reserved': 2, 'built': 1, 'truncated_reason': None} in builds
        assert out['builds cut short'] == ['  1 of 1 chained builds cut short', '    no reason recorded: 1']


# ---------------------------------------------------------------------------
# The lineage shadow's sections (task 13293)
# ---------------------------------------------------------------------------

#: A Tuesday of ISO week 2026-W50, and one of 2026-W51.
W50 = datetime(2026, 12, 8, 10, 0, tzinfo=UTC)
W51 = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
LINEAGE_NOW = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)


@dataclasses.dataclass(frozen=True)
class SeededDb:
    """A tmp events db whose rows are written by their writers' data functions, then stamped *at*."""

    path: Path
    store: EventStore

    @classmethod
    def at(cls, tmp_path: Path) -> SeededDb:
        path = empty_events_db(tmp_path)
        return cls(path, EventStore(path, run_id='lineage-shadow'))

    def emit(self, event_type: EventType, at: datetime, *, task_id: str | None = None,
             data: dict[str, Any], duration_ms: int | None = None) -> None:
        row_id = self.store.emit(event_type, task_id=task_id, phase='merge', data=data, duration_ms=duration_ms)
        assert row_id is not None
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute('UPDATE events SET timestamp=? WHERE id=?', (at.isoformat(), row_id))

    def shadow(self, at: datetime, site: ShadowSite, finding: ShadowFinding, body: ShadowBody) -> None:
        row = ShadowRow(site, finding, at.timestamp(), body)
        self.emit(EventType.merge_lineage_shadow, at, data=merge_lineage_shadow_data(row))

    def verify(self, at: datetime, task_id: str) -> None:
        self.emit(EventType.merge_verify, at, task_id=task_id, data={'passed': True}, duration_ms=60_000)

    def cancel(self, at: datetime, task_id: str, cause: VerifyCancelCause = VerifyCancelCause.CASCADE) -> None:
        cancel = VerifyCancel(cause, started_at=0.0, host='local')
        self.emit(
            EventType.merge_verify_cancelled, at, task_id=task_id,
            data=merge_verify_cancelled_data(cancel, now=30.0, window=VerifyDurationWindow(maxlen=8)),
        )


def dependent(task_id: str, *, running: bool) -> DependentRecord:
    return DependentRecord(f'mr-{task_id}', task_id, running, started_at=0.0)


def death(cause: DeathCause, detail: str | None, *dependents: DependentRecord) -> DeathDifference:
    return DeathDifference('dead0commit', cause, detail, 'mr-owner', tuple(dependents))


def cascade(task_id: str, *, running: bool, elapsed_secs: float | None) -> CascadeDifference:
    return CascadeDifference('mr-head', ('head0commit',), f'mr-{task_id}', task_id, running, elapsed_secs)


def launch(task_id: str, cause: DeathCause) -> LaunchDifference:
    return LaunchDifference(f'mr-{task_id}', task_id, 'base0commit', 'dead0commit', cause, None, 'mr-owner')


def not_judged(reason: NotJudgedReason) -> NotJudgedFinding:
    return NotJudgedFinding(reason, 'mr-x', None)


def two_weeks_of_shadow_rows(tmp_path: Path) -> SeededDb:
    """Shadow rows in 2026-W50 and 2026-W51, with the verify rows their death rows' dependents join to."""
    db = SeededDb.at(tmp_path)
    diff, nj = ShadowFinding.DIFFERENCE, ShadowFinding.NOT_JUDGED
    # W50: a red death with a matched running dependent (t1, 300 s later), a
    # dependent not running (t2) and a running one with no later row (t3).
    db.verify(W50 - timedelta(hours=1), 't1')
    db.shadow(W50, ShadowSite.DEATH, diff, death(
        DeathCause.RED, None,
        dependent('t1', running=True), dependent('t2', running=False), dependent('t3', running=True),
    ))
    db.verify(W50 + timedelta(seconds=300), 't1')
    db.verify(W50 + timedelta(seconds=400), 't2')
    db.shadow(W50 + timedelta(hours=1), ShadowSite.CASCADE, diff, cascade('t5', running=True, elapsed_secs=120.5))
    db.shadow(W50 + timedelta(hours=1), ShadowSite.CASCADE, diff, cascade('t6', running=False, elapsed_secs=50.0))
    db.shadow(W50 + timedelta(hours=2), ShadowSite.LAUNCH, diff, launch('t7', DeathCause.LEDGER))
    db.shadow(W50 + timedelta(hours=3), ShadowSite.BASE_CHOICE, nj, not_judged(NotJudgedReason.TRAIN))
    # W51: a withdrawn link's death, its running dependent cancelled 600 s later.
    db.shadow(W51, ShadowSite.DEATH, diff, death(DeathCause.LINK_DECIDED, 'withdrawn', dependent('t4', running=True)))
    db.cancel(W51 + timedelta(seconds=600), 't4')
    db.verify(W51 + timedelta(seconds=900), 't4')
    db.shadow(W51 + timedelta(hours=1), ShadowSite.CASCADE, diff, cascade('t8', running=True, elapsed_secs=30.0))
    db.shadow(W51 + timedelta(hours=1), ShadowSite.CASCADE, diff, cascade('t9', running=True, elapsed_secs=None))
    db.shadow(W51 + timedelta(hours=2), ShadowSite.LAUNCH, diff, launch('t10', DeathCause.LINK_DECIDED))
    db.shadow(W51 + timedelta(hours=2), ShadowSite.LAUNCH, diff, launch('t11', DeathCause.LINK_DECIDED))
    db.shadow(W51 + timedelta(hours=3), ShadowSite.LAUNCH, nj, not_judged(NotJudgedReason.DOCS_LANE))
    db.shadow(W51 + timedelta(hours=3), ShadowSite.LAUNCH, nj, not_judged(NotJudgedReason.GATE_PARKED))
    db.shadow(W51 + timedelta(hours=4), ShadowSite.DETECTOR, ShadowFinding.FAILED, FailedFinding('KeyError', "'x'"))
    db.emit(EventType.merge_lineage_shadow, W51 + timedelta(hours=5), data={'site': 'nowhere'})
    return db


class TestLineageShadowSections:
    """Plain sync tests over a seeded db: the readout's reader refuses a thread running an event loop (INV-8)."""

    def lineage_report(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> tuple[list[str], dict[str, list[str]]]:
        out = run_readout(two_weeks_of_shadow_rows(tmp_path).path, capsys, window='14d', now=LINEAGE_NOW)
        found = sections(out)
        assert list(found)[-len(LINEAGE_SECTIONS):] == list(LINEAGE_SECTIONS)
        return header(out), {title: counted(found[title]) for title in LINEAGE_SECTIONS}

    def test_rows_are_counted_per_iso_week_by_site_and_finding(self, tmp_path, capsys):
        _, report = self.lineage_report(tmp_path, capsys)

        assert report['lineage shadow rows by week'] == [
            '  2026-W50',
            '    cascade difference: 2',
            '    base_choice not_judged: 1',
            '    death difference: 1',
            '    launch difference: 1',
            '  2026-W51',
            '    cascade difference: 2',
            '    launch difference: 2',
            '    launch not_judged: 2',
            '    death difference: 1',
            '    detector failed: 1',
        ]

    def test_seconds_after_a_death_join_each_running_dependent_to_its_next_verify_row(self, tmp_path, capsys):
        """t1's earlier verify and t2 (not running) do not count; t3 has no later row in the window."""
        _, report = self.lineage_report(tmp_path, capsys)

        assert report['verify seconds run after a base died, by cause'] == [
            '  link_decided withdrawn: 600.0s, n 1',
            '  red: 300.0s, n 1',
            '  unmatched: 1',
        ]

    def test_the_cascade_seconds_sum_the_running_non_dependents_per_week(self, tmp_path, capsys):
        """t6 was not running and has no verify row; t9's start was not recorded."""
        _, report = self.lineage_report(tmp_path, capsys)

        assert report['non-dependent verify seconds a cascade cancelled or threw away'] == [
            '  cancelled while running: 150.5s, n 2, on 2 days',
            '    2026-W50  120.5s, n 1',
            '    2026-W51  30.0s, n 1',
            '  passed, then thrown away: 0.0s, n 0, on 0 days',
            '  finished or not started, no passing verify found: 1',
            '  elapsed not recorded: 1',
        ]

    def test_launches_on_a_dead_base_and_not_judged_rows_are_counted(self, tmp_path, capsys):
        _, report = self.lineage_report(tmp_path, capsys)

        assert report['launches on a lineage-dead base'] == ['  link_decided: 2', '  ledger: 1']
        assert report['not judged'] == ['  docs_lane: 1', '  gate_parked: 1', '  train: 1']

    def test_an_undecodable_shadow_row_is_counted_skipped(self, tmp_path, capsys):
        lines, _ = self.lineage_report(tmp_path, capsys)

        assert f'{SKIPPED_PREFIX}merge_lineage_shadow 1' in lines

    def test_with_shadow_rows_but_none_of_a_kind_the_section_says_none(self, tmp_path, capsys):
        """The shadow ran and wrote rows; a section none of them feeds records none, not 'no rows yet'."""
        db = SeededDb.at(tmp_path)
        db.shadow(W51, ShadowSite.DETECTOR, ShadowFinding.FAILED, FailedFinding('KeyError', "'x'"))

        out = run_readout(db.path, capsys, window='14d', now=LINEAGE_NOW)

        report = {title: counted(sections(out)[title]) for title in LINEAGE_SECTIONS}
        assert report == {
            'lineage shadow rows by week': ['  2026-W51', '    detector failed: 1'],
            'base choices that differ from the lineage tip': ['  none'],
            'verify seconds run after a base died, by cause': ['  none'],
            'non-dependent verify seconds a cascade cancelled or threw away': ['  none'],
            'launches on a lineage-dead base': ['  none'],
            'not judged': ['  none'],
        }

    def lineage_section_of(
        self, db: SeededDb, title: str, capsys: pytest.CaptureFixture[str],
    ) -> list[str]:
        return counted(sections(run_readout(db.path, capsys, window='14d', now=LINEAGE_NOW))[title])

    def test_refusals_of_a_lineage_live_tip_are_counted_apart_by_chooser_and_reason(self, tmp_path, capsys):
        """Today naming no tip where the lineage names one is a refusal; any other difference is not."""
        db = SeededDb.at(tmp_path)
        diff = ShadowFinding.DIFFERENCE
        for chooser, today_tip, reason, lineage_tip in (
            (Chooser.OFFER, None, 'tip_dead', 'sha-n'),
            (Chooser.OFFER, None, 'tip_dead', 'sha-m'),
            (Chooser.CLAIM, None, 'tip_dead', 'sha-n'),
            (Chooser.DISPATCH, 'sha-a', 'live_tip', None),
            (Chooser.DETECTOR, 'sha-a', 'live_tip', 'sha-b'),
        ):
            db.shadow(W51, ShadowSite.BASE_CHOICE, diff, BaseChoiceDifference(
                chooser, None, today_tip, reason, lineage_tip, None if lineage_tip is None else 'mr-n',
            ))
        db.shadow(W51, ShadowSite.BASE_CHOICE, ShadowFinding.NOT_JUDGED, not_judged(NotJudgedReason.TRAIN))

        assert self.lineage_section_of(db, 'base choices that differ from the lineage tip', capsys) == [
            '  refused a lineage-live tip: 2',
            '    offer tip_dead: 2',
            '    claim tip_dead: 1',
            '  other differences: 1',
            '    detector live_tip: 1',
            '    dispatch live_tip: 1',
        ]

    def base_choice_section_of(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
        *choices: tuple[Chooser, str | None, str | None, str, str],
    ) -> list[str]:
        db = SeededDb.at(tmp_path)
        for chooser, request_id, today_tip, reason, lineage_tip in choices:
            db.shadow(W51, ShadowSite.BASE_CHOICE, ShadowFinding.DIFFERENCE, BaseChoiceDifference(
                chooser, request_id, today_tip, reason, lineage_tip, f'mr-of-{lineage_tip}',
            ))
        return self.lineage_section_of(db, 'base choices that differ from the lineage tip', capsys)

    def test_a_disagreement_several_choosers_met_is_one_in_the_heading(self, tmp_path, capsys):
        assert self.base_choice_section_of(
            tmp_path, capsys,
            (Chooser.OFFER, None, None, 'tip_dead', 'sha-n'),
            (Chooser.REANCHOR, None, None, 'tip_dead', 'sha-n'),
            (Chooser.CLAIM, 'mr-x', None, 'tip_dead', 'sha-n'),
            (Chooser.CLAIM, 'mr-y', None, 'tip_dead', 'sha-n'),
            (Chooser.DETECTOR, None, None, 'tip_dead', 'sha-n'),
            (Chooser.OFFER, None, None, 'tip_dead', 'sha-m'),
            (Chooser.DETECTOR, None, None, 'tip_vacated', 'sha-k'),
            (Chooser.DISPATCH, 'mr-x', 'sha-a', 'live_tip', 'sha-b'),
            (Chooser.OFFER, None, 'sha-a', 'live_tip', 'sha-b'),
            (Chooser.DETECTOR, None, 'sha-c', 'live_tip', 'sha-d'),
        ) == [
            '  refused a lineage-live tip: 2',
            '    claim tip_dead: 2',
            '    offer tip_dead: 2',
            '    detector tip_dead: 1',
            '    detector tip_vacated: 1',
            '    reanchor tip_dead: 1',
            '  other differences: 1',
            '    detector live_tip: 1',
            '    dispatch live_tip: 1',
            '    offer live_tip: 1',
        ]

    def test_a_tip_refused_for_two_reasons_is_two_in_the_heading(self, tmp_path, capsys):
        section = self.base_choice_section_of(
            tmp_path, capsys,
            (Chooser.OFFER, None, None, 'tip_dead', 'sha-n'),
            (Chooser.CLAIM, 'mr-x', None, 'tip_vacated', 'sha-n'),
        )
        assert section[0] == '  refused a lineage-live tip: 2'

    @pytest.mark.parametrize('changed', [
        {'today_tip': 'sha-c'},
        {'today_reason': 'tip_dead'},
        {'lineage_tip': 'sha-d'},
        {'lineage_owner': 'mr-d'},
    ], ids=lambda changed: next(iter(changed)))
    def test_disagreements_that_differ_in_one_part_are_two_in_the_heading(self, tmp_path, capsys, changed):
        offered = BaseChoiceDifference(Chooser.OFFER, None, 'sha-a', 'live_tip', 'sha-b', 'mr-b')
        dispatched = dataclasses.replace(offered, chooser=Chooser.DISPATCH, request_id='mr-x', **changed)
        db = SeededDb.at(tmp_path)
        for choice in (offered, dispatched):
            db.shadow(W51, ShadowSite.BASE_CHOICE, ShadowFinding.DIFFERENCE, choice)

        section = self.lineage_section_of(db, 'base choices that differ from the lineage tip', capsys)
        assert section[0] == '  other differences: 2'

    def test_a_refusal_only_the_detector_met_is_no_base_decision(self, tmp_path, capsys):
        assert self.base_choice_section_of(
            tmp_path, capsys, (Chooser.DETECTOR, None, None, 'tip_dead', 'sha-n'),
        ) == ['  refused a lineage-live tip: 0', '    detector tip_dead: 1']

    def test_a_verify_under_two_deaths_is_counted_once_under_the_earlier(self, tmp_path, capsys):
        """A link withdrawn, then a red below it: one verify end, counted from the first death."""
        db = SeededDb.at(tmp_path)
        diff = ShadowFinding.DIFFERENCE
        db.shadow(W51 + timedelta(seconds=100), ShadowSite.DEATH, diff, death(
            DeathCause.RED, None, dependent('tx', running=True),
        ))
        db.shadow(W51, ShadowSite.DEATH, diff, death(
            DeathCause.LINK_DECIDED, 'withdrawn', dependent('tx', running=True),
        ))
        db.verify(W51 + timedelta(seconds=500), 'tx')

        assert self.lineage_section_of(db, 'verify seconds run after a base died, by cause', capsys) == [
            '  link_decided withdrawn: 500.0s, n 1',
            '  already counted under an earlier death: 1',
        ]


# ---------------------------------------------------------------------------
# The known-red rows (rotating-schedule PRD 6.12 row 3, task 12442)
# ---------------------------------------------------------------------------


def expected_tally(counts: Counter[str], *, depth: int = 2) -> list[str]:
    return [f'{"  " * depth}{label}: {count}' for label, count in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]


async def readout_of_db(db: Path, capsys: pytest.CaptureFixture[str]) -> tuple[dict[str, list[str]], datetime]:
    """The readout's sections over *db* for the day up to a minute after its last row, and that instant."""
    now = last_row_at(db) + timedelta(minutes=1)
    return sections(await asyncio.to_thread(run_readout, db, capsys, window='1d', now=now)), now


def release_lines(rows: list[Row]) -> list[str]:
    sources = Counter(row['data']['source'] for row in rows)
    counts = Counter(str(row['data']['release_count']) for row in rows)
    return ['  by source', *expected_tally(sources), '  by release count', *expected_tally(counts)]


@pytest.mark.asyncio
class TestKnownRedSections:

    async def test_scenario_18_a_verify_passed_over_t_and_one_root_control_release(self, tmp_path, capsys):
        ran = await scenario_18(tmp_path)
        assert ran.outcomes['R'].status == 'done'

        out, now = await readout_of_db(ran.scene.events_db, capsys)

        verifies = [row['data'] for row in await scene_rows(ran.scene.events_db, EventType.merge_verify, now)]
        over = [
            data for data in verifies
            if data['passed'] and (data['over_known_red']['checks'] or data['over_known_red']['overflow'])
        ]
        assert len(over) == 1
        passed_over = Counter(check['test_id'] for data in over for check in data['over_known_red']['checks'])
        assert passed_over == {T: 1}
        assert out['verifies that passed over a known red'] == [f'  verifies {len(over)}', *expected_tally(passed_over)]
        released = await scene_rows(ran.scene.events_db, EventType.merge_main_red_release, now)
        assert [(row['data']['source'], row['data']['release_count']) for row in released] == [('ROOT_CONTROL', 1)]
        assert out['known-red releases, by source and by release count'] == release_lines(released)

    async def test_scenario_23_the_scan_s_releases_are_counted_by_source(self, tmp_path, capsys):
        ran = await scenario_23(tmp_path)

        out, now = await readout_of_db(ran.scene.events_db, capsys)

        released = await scene_rows(ran.scene.events_db, EventType.merge_main_red_release, now)
        assert Counter(row['data']['source'] for row in released) == {'SCAN': 3}
        assert out['known-red releases, by source and by release count'] == release_lines(released)

    async def test_scenario_36_leaks_by_class_and_the_causing_landing(self, tmp_path, capsys):
        rig = await rig_of(tmp_path, ByShaRunner(red_from(3, LEAK_T, LEAK_W)))
        await rig.arm(LEAK_T)
        await rig.arm(LEAK_W)
        await rig.tracker.run_pass()
        await rig.tracker.run_pass()

        out, now = await readout_of_db(rig.scene.db, capsys)

        leaks = [row['data'] for row in await scene_rows(rig.scene.db, EventType.merge_schedule_leak, now)]
        classified = [data for data in leaks if data['transition'] == 'classified']
        by_class = Counter(data['leak_class'] for data in classified)
        assert set(by_class) == {'SCHEDULE'}
        assert out['leaks by class'] == expected_tally(by_class, depth=1)
        caused = [data for data in classified if data['cause_task_id'] is not None]
        assert {data['cause_task_id'] for data in caused} == {'103'}
        assert out['landed requests named as a causing landing'] == [
            f'  task 103: rows {len(caused)}  classes {",".join(sorted({d["leak_class"] for d in caused}))}',
        ]
