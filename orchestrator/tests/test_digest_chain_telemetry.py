"""Tests for the digest's deep merge-ahead chain telemetry: the windowed reader and its rendered section (task 3188 ε)."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import sqlite3
from pathlib import Path

import pytest
from shared.chain_telemetry import (
    ChainBucket,
    ChainLandingSources,
    ChainShare,
    ChainTelemetry,
    RedMainAttribution,
)
from test_digest import _make_digest_inputs

import orchestrator.digest as digest
from orchestrator.event_store import EventStore
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_rule import Candidate, Caps, Kind, plan_members
from orchestrator.merge_lane.observation import ChainBuild, merge_observation_data, skipped_facts
from orchestrator.merge_lane.rule_rates import start_rates
from orchestrator.merge_lane.types import MergeOutcome, MergeRoute, TerminalOutcomeRecord
from orchestrator.merge_lane.vouching_verdict import LandingAttribution

_WINDOW_START = '2026-05-10T00:00:00+00:00'
_WINDOW_END = '2026-05-10T23:59:59+00:00'
_SECTION = '## Deep merge-ahead chains'


def _seed_chain_events_db(
    db_path: Path, rows: list[tuple[str, str, str, dict | str]],
) -> None:
    """Seed ``(timestamp, run_id, event_type, data)`` rows into a real-schema events DB.

    A str ``data`` is written verbatim, so a caller can store corrupt JSON.
    """
    EventStore(db_path, 'run-test')
    conn = sqlite3.connect(str(db_path))
    try:
        for ts, run_id, event_type, data in rows:
            raw = data if isinstance(data, str) else json.dumps(data)
            conn.execute(
                'INSERT INTO events (timestamp, run_id, task_id, event_type, data) '
                'VALUES (?, ?, ?, ?, ?)',
                (ts, run_id, 't', event_type, raw),
            )
        conn.commit()
    finally:
        conn.close()


def _in_window(hour: int) -> str:
    return f'2026-05-10T{hour:02d}:00:00+00:00'


def _read_result(db_path: Path) -> ChainTelemetry | None:
    return asyncio.run(digest.chain_telemetry_in_window(db_path, _WINDOW_START, _WINDOW_END))


def _read(db_path: Path) -> ChainTelemetry:
    telemetry = _read_result(db_path)
    assert telemetry is not None, 'the chain telemetry read failed'
    return telemetry


def _row_id(db_path: Path, data: str) -> int:
    """The id of the one seeded events row whose stored data is *data*."""
    conn = sqlite3.connect(str(db_path))
    try:
        [(row_id,)] = conn.execute('SELECT id FROM events WHERE data = ?', (data,)).fetchall()
    finally:
        conn.close()
    return row_id


def _digest_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if r.levelno >= logging.WARNING and r.name == 'orchestrator.digest'
    ]


class TestChainTelemetryInWindow:
    def test_combines_verify_and_finalized_rows(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'events.db'
        _seed_chain_events_db(db_path, [
            (_in_window(1), 'run-a', 'merge_verify', {'chain_items': 1, 'passed': True}),
            (_in_window(2), 'run-a', 'merge_verify', {'chain_items': 3, 'passed': True}),
            (_in_window(3), 'run-a', 'merge_verify', {'chain_items': 3, 'passed': False}),
            (_in_window(4), 'run-a', 'merge_finalized', {'state': 'done', 'landed_via_chain': 1}),
            (_in_window(5), 'run-a', 'merge_finalized', {'state': 'done', 'landed_via_chain': 1}),
            (_in_window(6), 'run-a', 'merge_finalized', {'state': 'done', 'landed_via_chain': None}),
        ])
        telemetry = _read(db_path)
        assert telemetry.chain_items_histogram == {1: ChainBucket(1, 1), 3: ChainBucket(1, 2)}, (
            f'{telemetry=}'
        )
        assert (telemetry.deep_verifies, telemetry.deep_failures) == (2, 1), f'{telemetry=}'
        assert telemetry.items_landed_via_chain == 2, f'{telemetry=}'
        assert telemetry.items_landed_per_deep_verify == 1.0, f'{telemetry=}'

    def test_numerator_and_denominator_share_the_window(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'events.db'
        _seed_chain_events_db(db_path, [
            ('2026-05-09T23:59:59+00:00', 'run-a', 'merge_verify',
             {'chain_items': 2, 'passed': True}),
            (_in_window(1), 'run-a', 'merge_verify', {'chain_items': 2, 'passed': True}),
            (_in_window(2), 'run-a', 'merge_finalized', {'state': 'done', 'landed_via_chain': 1}),
            ('2026-05-11T00:00:01+00:00', 'run-a', 'merge_finalized',
             {'state': 'done', 'landed_via_chain': 1}),
        ])
        telemetry = _read(db_path)
        assert telemetry.deep_verifies == 1, f'{telemetry=}'
        assert telemetry.items_landed_via_chain == 1, f'{telemetry=}'

    def test_other_event_types_are_ignored(self, tmp_path: Path) -> None:
        # A merge_attempt is read for its main_health_red rows only, so its
        # verify-shaped keys count nowhere.
        db_path = tmp_path / 'events.db'
        _seed_chain_events_db(db_path, [
            (_in_window(1), 'run-a', 'merge_attempt',
             {'outcome': 'done', 'chain_items': 2, 'passed': True}),
            (_in_window(2), 'run-a', 'speculative_merge', {'landed_via_chain': 1}),
        ])
        assert _read(db_path) == ChainTelemetry(), f'{_read(db_path)=}'

    def test_rows_from_every_run_are_counted(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'events.db'
        _seed_chain_events_db(db_path, [
            (_in_window(1), 'run-a', 'merge_verify', {'chain_items': 2, 'passed': True}),
            (_in_window(2), 'run-b', 'merge_verify', {'chain_items': 2, 'passed': True}),
        ])
        telemetry = _read(db_path)
        assert telemetry.deep_verifies == 2, f'{telemetry=}'

    def test_missing_db_returns_neutral_value_and_creates_no_file(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'no-such.db'
        assert _read(db_path) == ChainTelemetry()
        assert not db_path.exists(), 'chain_telemetry_in_window must not create a stub DB file'

    def test_schema_less_db_reads_as_unavailable_with_one_warning(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        # A failed read is not an empty window: None, never ChainTelemetry().
        db_path = tmp_path / 'schema-less.db'
        sqlite3.connect(str(db_path)).close()
        with caplog.at_level(logging.WARNING, logger='orchestrator.digest'):
            telemetry = _read_result(db_path)
        assert telemetry is None, f'{telemetry=}'
        warnings = _digest_warnings(caplog)
        assert len(warnings) == 1, f'{[r.message for r in warnings]}'

    @pytest.mark.parametrize('corrupt', ['{not json', '[2, 3]'], ids=['unparseable', 'not-an-object'])
    def test_corrupt_payload_reads_as_unavailable_and_warns_naming_the_row(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, corrupt: str,
    ) -> None:
        # The read model owns the malformed-row rule once: a row the producer
        # could not have written is named, never skipped (amendment
        # esc-10621-2 (a)). The digest maps it to an unavailable section, so
        # a failed read cannot pass for a clean window.
        db_path = tmp_path / 'events.db'
        _seed_chain_events_db(db_path, [
            (_in_window(1), 'run-a', 'merge_verify', {'chain_items': 2, 'passed': True}),
            (_in_window(2), 'run-a', 'merge_verify', corrupt),
            (_in_window(3), 'run-a', 'merge_finalized', {'state': 'done', 'landed_via_chain': 1}),
        ])
        corrupt_id = _row_id(db_path, corrupt)
        with caplog.at_level(logging.WARNING, logger='orchestrator.digest'):
            telemetry = _read_result(db_path)
        assert telemetry is None, f'{telemetry=}'
        warnings = _digest_warnings(caplog)
        assert len(warnings) == 1, f'{[r.getMessage() for r in warnings]}'
        assert f'events row {corrupt_id}' in warnings[0].getMessage(), warnings[0].getMessage()

    def test_the_window_is_half_open(self, tmp_path: Path) -> None:
        # harness passes the last window's end as the next start, so
        # consecutive digests tile and a boundary row counts exactly once.
        db_path = tmp_path / 'events.db'
        _seed_chain_events_db(db_path, [
            (_WINDOW_START, 'run-a', 'merge_verify', {'chain_items': 2, 'passed': True}),
            (_WINDOW_END, 'run-a', 'merge_verify', {'chain_items': 3, 'passed': False}),
            (_WINDOW_START, 'run-a', 'merge_finalized', {'state': 'done', 'landed_via_chain': 1}),
            (_WINDOW_END, 'run-a', 'merge_finalized', {'state': 'done', 'landed_via_chain': 1}),
        ])
        telemetry = _read(db_path)
        assert telemetry.chain_items_histogram == {2: ChainBucket(1, 1)}, f'{telemetry=}'
        assert (telemetry.deep_verifies, telemetry.deep_failures) == (1, 0), f'{telemetry=}'
        assert telemetry.items_landed_via_chain == 1, f'{telemetry=}'


def _section(md: str) -> str:
    return md.split(_SECTION, 1)[1].split('\n## ', 1)[0]


def _render(telemetry: ChainTelemetry | None) -> str:
    inputs = _make_digest_inputs()
    inputs.chain_telemetry = telemetry
    return digest.render_digest_markdown(inputs)


class TestRenderDigestChainTelemetrySection:
    def test_digest_inputs_default_to_the_neutral_value(self) -> None:
        assert _make_digest_inputs().chain_telemetry == ChainTelemetry()

    def test_histogram_rows_render_in_ascending_order(self) -> None:
        section = _section(_render(ChainTelemetry(
            chain_items_histogram={4: ChainBucket(2, 2), 1: ChainBucket(9, 12)},
            deep_verifies=2,
            deep_fail_rate=0.0,
            items_landed_via_chain=8,
            items_landed_per_deep_verify=4.0,
        )))
        one = re.search(r'^\| 1 \| 12 \| 9 \| 75\.0% \|$', section, re.MULTILINE)
        four = re.search(r'^\| 4 \| 2 \| 2 \| 100\.0% \|$', section, re.MULTILINE)
        assert one and four, section
        assert one.start() < four.start(), section

    def test_rates_render_from_populated_telemetry(self) -> None:
        section = _section(_render(ChainTelemetry(
            chain_items_histogram={4: ChainBucket(1, 2)},
            deep_verifies=2,
            deep_failures=1,
            deep_fail_rate=0.5,
            items_landed_via_chain=8,
            items_landed_per_deep_verify=4.0,
            excluded_legacy_depth=7,
        )))
        assert re.search(r'^- Items landed per deep verify: 4\.00$', section, re.MULTILINE), section
        assert re.search(r'^- Deep-fail rate: 50\.0% \(1/2\)$', section, re.MULTILINE), section
        assert re.search(r'^- Excluded legacy depth>=2 events: 7$', section, re.MULTILINE), section

    def test_no_deep_verify_renders_rates_as_not_available(self) -> None:
        section = _section(_render(ChainTelemetry(
            chain_items_histogram={1: ChainBucket(3, 3)}, items_landed_via_chain=2,
        )))
        assert re.search(r'^- Items landed per deep verify: n/a$', section, re.MULTILINE), section
        assert re.search(r'^- Deep-fail rate: n/a$', section, re.MULTILINE), section

    def test_neutral_value_renders_placeholders(self) -> None:
        section = _section(_render(ChainTelemetry()))
        assert re.search(r'^_none_$', section, re.MULTILINE), section
        assert re.search(r'^- Items landed per deep verify: n/a$', section, re.MULTILINE), section
        assert re.search(r'^- Deep-fail rate: n/a$', section, re.MULTILINE), section
        assert re.search(r'^- Excluded legacy depth>=2 events: 0$', section, re.MULTILINE), section

    def test_a_failed_read_renders_unavailable_not_zero(self, tmp_path: Path) -> None:
        # A malformed merge_attempt names its row in the read model; the
        # digest must not then print the canary stop-rule line as 0 of 0.
        db_path = tmp_path / 'events.db'
        _seed_canary_rows(db_path)
        _seed_chain_events_db(db_path, [(_in_window(7), 'run-a', 'merge_attempt', {'task': 't'})])

        section = _section(_render(_read_result(db_path)))

        assert _line(
            section, r'^_unavailable: chain telemetry could not be read .*; the orchestrator log names why_$',
        ), section
        assert not _line(section, r'^- '), section
        assert not _line(section, r'^_none_$'), section

    def test_section_sits_between_rollup_and_stale_lanes(self) -> None:
        md = _render(ChainTelemetry())
        rollup = md.index('## Per-(model×role) rollup')
        chains = md.index(_SECTION)
        stale = md.index('## Stale lane assignments')
        assert rollup < chains < stale, md


# ---------------------------------------------------------------------------
# The deep-merge canary lines (task 7925), from rows the real constructors build


def _eligible_observation(build: ChainBuild) -> dict:
    """A merge_observation payload of a dispatch the batch rule planned."""
    rule_plan = plan_members(
        Candidate('req-1', Kind.NEW), [Candidate('req-2', Kind.NEW)],
        start_rates(MergeEvidenceConfig()), caps=Caps(max_fresh=12, max_total=24), scanning=False,
    )
    return merge_observation_data(
        observation_id='obs-1', request_id='req-1', merge_commit='m1', tree=None,
        facts=skipped_facts(host='local'), rule_plan=rule_plan, chain_build=build,
    )


def _chain_landing(merge_sha: str, route: MergeRoute | None) -> dict:
    """The merge_finalized payload of a request a chain walk landed at *merge_sha*."""
    record = TerminalOutcomeRecord.of_outcome(
        request_id=f'mr-{merge_sha}', task_id='t', branch='t', snapshot_tip=None, generation=1,
        outcome=MergeOutcome('done', merge_sha=merge_sha).attributed(
            LandingAttribution(landed_via_chain=1),
        ),
        lane=None, route=route,
    )
    return record.merge_finalized_data(absorbed_request_ids=[], queue_to_land_secs=None)


def _seed_canary_rows(db_path: Path) -> None:
    _seed_chain_events_db(db_path, [
        (_in_window(1), 'run-a', 'merge_observation', _eligible_observation(ChainBuild(3, 3, None))),
        (_in_window(2), 'run-a', 'merge_observation', _eligible_observation(ChainBuild(3, 1, None))),
        (_in_window(3), 'run-a', 'merge_observation', _eligible_observation(ChainBuild(1, 1, None))),
        (_in_window(4), 'run-a', 'merge_finalized', _chain_landing('A', MergeRoute.MCP)),
        (_in_window(5), 'run-a', 'merge_finalized', _chain_landing('B', None)),
        (_in_window(6), 'run-a', 'merge_attempt', {'outcome': 'main_health_red', 'main_sha': 'A'}),
    ])


def _line(section: str, pattern: str) -> bool:
    return re.search(pattern, section, re.MULTILINE) is not None


class TestDeepMergeCanaryLines:
    def test_the_window_reads_the_canary_measures(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'events.db'
        _seed_canary_rows(db_path)

        telemetry = _read(db_path)

        assert telemetry.chain_share == ChainShare(
            eligible_dispatches=3, chain_builds=1, build_fallbacks=1,
        ), f'{telemetry.chain_share=}'
        assert dict(telemetry.chain_landing_sources.by_source) == {'mcp': 1}, f'{telemetry=}'
        assert telemetry.chain_landing_sources.null_source == 1, f'{telemetry=}'
        assert telemetry.red_main_attribution == RedMainAttribution(
            red_mains=1, chain_attributed=1,
        ), f'{telemetry.red_main_attribution=}'

    def test_the_section_renders_the_canary_measures(self, tmp_path: Path) -> None:
        db_path = tmp_path / 'events.db'
        _seed_canary_rows(db_path)

        section = _section(_render(_read(db_path)))

        assert _line(
            section,
            r'^- Chain share of eligible dispatches: 33\.3% \(1/3\); planned but fell back: 1; '
            r'unreadable observations: 0$',
        ), section
        assert _line(
            section,
            r'^- MCP singles landed via a chain: 1 \(chain landings by source: workflow 1, mcp 1; '
            r'source unrecorded: 0\)$',
        ), section
        assert _line(
            section,
            r'^- Chain-attributed red mains: 1 of 1 red main SHAs \(red-main rows with no SHA: 0\)$',
        ), section

    def test_no_eligible_dispatch_renders_the_share_as_not_available(self) -> None:
        section = _section(_render(ChainTelemetry(chain_share=ChainShare(unreadable=2))))

        assert _line(
            section,
            r'^- Chain share of eligible dispatches: n/a; planned but fell back: 0; '
            r'unreadable observations: 2$',
        ), section

    def test_no_chain_landing_renders_zero_mcp_singles(self) -> None:
        section = _section(_render(ChainTelemetry(
            chain_landing_sources=ChainLandingSources(), red_main_attribution=RedMainAttribution(),
        )))

        assert _line(
            section,
            r'^- MCP singles landed via a chain: 0 \(chain landings by source: workflow 0; '
            r'source unrecorded: 0\)$',
        ), section
        assert _line(
            section,
            r'^- Chain-attributed red mains: 0 of 0 red main SHAs \(red-main rows with no SHA: 0\)$',
        ), section
