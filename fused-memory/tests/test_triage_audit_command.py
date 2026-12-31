"""The write-triage audit command (PRD plans/write-triage-shadow-prd.md leaf ε).

``scripts/triage_audit.py`` is loaded by path and driven through
``main(argv, deps_factory=...)``. The factory is the script's own
``open_deps`` with its seams bound: the conftest ``make_fake_maintenance_stores``
stand-in for the READS service, the replayable recorded reader transports, a
fixed environment for the route keys and, except where a test needs the real
δ2 command, a fast stand-in renderer. Everything else is real: the config file
the script loads, the rollout store, ``link_heal.db``, the audit ledger and its
run lock under a temporary data dir.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import sqlite3
import sys
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml
from _fm_helpers import load_script_module
from _triage_audit_fixtures import (
    CHILD_TEXT,
    PARENT_TEXT,
    LinkHealBuilder,
    ReplayReaderCall,
    SweptLink,
    TrialBuilder,
    tagged,
)
from _triage_observer_fixtures import REPLAY_WINDOW, store_at
from df_pytest_child_env import workspace_child_env

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.maintenance._utils import ServiceOpen
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.link_heal_ledger import LEDGER_FILENAME, LinkHealLedger, RunLock
from fused_memory.maintenance.triage_audit_ledger import (
    AuditLedger,
    RouteState,
    RunOutcome,
    ledger_path,
)
from fused_memory.maintenance.triage_audit_render import RECORDED_RECALL_MODULE, RendererCommand
from fused_memory.maintenance.triage_audit_setup import expected_adjudicator, expected_policy_digest
from fused_memory.maintenance.triage_readers import ReaderFault, ReaderId
from fused_memory.services.memory_service import MemoryService
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EvaluatedCursor,
    EvaluatedTrial,
    Phase,
    TransitionCause,
    TransitionRequest,
)
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import (
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)
from fused_memory.services.write_journal import WriteJournal

# Medium: real sqlite stores, and the preflight test runs the δ2 renderer subprocess.
pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPT_PATH = Path(__file__).resolve().parents[1] / 'scripts' / 'triage_audit.py'
cli = load_script_module(SCRIPT_PATH, mod_name='triage_audit_cli')

OPUS_KEY_ENV = 'TRIAGE_AUDIT_OPUS_KEY'
ASTRA_KEY_ENV = 'TRIAGE_AUDIT_ASTRA_KEY'
ENVIRON = {OPUS_KEY_ENV: 'synthetic-opus-key', ASTRA_KEY_ENV: 'synthetic-astra-key'}
#: A fixed preflight time, so the UTC-day call budget does not depend on the wall clock.
PREFLIGHT_AT = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)

ROUTED = {
    'enabled': True,
    'opus': {'base_url': 'http://127.0.0.1:8787', 'api_key_env': OPUS_KEY_ENV},
    'astra': {'api_key_env': ASTRA_KEY_ENV},
}

FAST_RENDERER_SOURCE = r"""
import json, sys
document = json.load(sys.stdin)
shown = []
for section in document['sections']:
    for entry in json.loads(section['reply'])['results']:
        shown.append(entry.get('content') or '')
        shown.extend(
            '- [Related note (separate record) · %s · undated] %s' % (note.get('id'), note.get('content') or '')
            for note in entry.get('related_notes') or ()
        )
print(json.dumps({'renderer': {'related_notes': VERSION}, 'context': '\n'.join(shown)}))
"""


def fast_renderer(version: int = 1) -> RendererCommand:
    return RendererCommand(
        argv=(sys.executable, '-c', FAST_RENDERER_SOURCE.replace('VERSION', str(version))), timeout=30.0, renderer_version=1,
    )


class Workspace:
    """A temporary data dir, the config file the script reads, and the doubles behind its seams."""

    def __init__(self, root: Path, make_fake_maintenance_stores) -> None:
        self.root = root
        self.data_dir = root / 'data'
        self.data_dir.mkdir()
        self.config_path = root / 'fused-memory.yaml'
        self.opus = ReplayReaderCall.answering('opus', harm='opus_harm_unclear.json')
        self.astra = ReplayReaderCall.answering('astra')
        self.service = MagicMock(spec=MemoryService)
        # Every earlier record is childless: build_grouped_document's exact count answers zero.
        self.service.count_memories_by_metadata = AsyncMock(return_value=0)
        self.write_journal = AsyncMock(spec=WriteJournal)
        self.graphiti = MagicMock()
        self.mem0 = MagicMock()
        self.make_stores = make_fake_maintenance_stores
        self.stores = None
        self.write_config()

    def write_config(self, **triage_audit: Any) -> None:
        self.config_path.write_text(yaml.safe_dump({
            'reconciliation': {'data_dir': str(self.data_dir)},
            'triage_audit': triage_audit,
        }))

    def call(self, route):
        return self.opus if route.reader is ReaderId.OPUS else self.astra

    def factory(
        self, *, renderer: RendererCommand | None = None, environ=ENVIRON,
        clock: Callable[[], datetime] | None = None, stores_factory: Callable[..., Any] | None = None,
    ):
        def fake_stores(*args, config=None, **kwargs):
            if self.stores is None:
                self.stores = self.make_stores(
                    config, self.service, graphiti=self.graphiti, mem0=self.mem0,
                    write_journal=self.write_journal,
                )
            return self.stores(*args, config=config, **kwargs)

        timing = {} if clock is None else {'clock': clock}
        return partial(
            cli.open_deps, stores_factory=stores_factory or fake_stores, call_factory=self.call, environ=environ,
            renderer=renderer or fast_renderer(), **timing,
        )

    def main(self, *args: str, capsys, **factory: Any) -> tuple[int, Any]:
        code = cli.main([*args, '--config', str(self.config_path)], deps_factory=self.factory(**factory))
        out = capsys.readouterr().out
        return code, json.loads(out) if out.strip() else None

    def audit(self) -> AuditLedger:
        return AuditLedger(ledger_path(self.data_dir), config=TriageAuditConfig())

    def link_heal(self) -> LinkHealBuilder:
        return LinkHealBuilder(self.data_dir / LEDGER_FILENAME)


def unreachable_stores(**open_: Any):
    """A ``maintenance_stores`` whose opening fails, as its Graphiti does while FalkorDB is down."""
    raise ConnectionError('FalkorDB is down')


@pytest.fixture
def ws(tmp_path: Path, make_fake_maintenance_stores) -> Workspace:
    return Workspace(tmp_path, make_fake_maintenance_stores)


def populate(ws: Workspace) -> None:
    """A live SHADOW epoch with one retained control and one preview-bearing separation, both swept."""

    async def build() -> None:
        store = store_at(ws.data_dir)
        await store.open()
        try:
            armed = await store.arm_epoch(ArmRequest(
                release_id='rel-cli', policy_digest=expected_policy_digest(),
                expected_prior_epoch=None, at=cli_now(-2),
            ))
            assert armed.state is not None
            moved = await store.transition(TransitionRequest(
                epoch_id=armed.state.epoch_id, expected_version=armed.state.version,
                target=Phase.SHADOW, cause=TransitionCause.PROMOTED, at=cli_now(-1),
            ))
            assert moved.state is not None
            trials = TrialBuilder(store, moved.state, start=cli_now(-1))
            await trials.trial('w-a', minute=1, action=ObservedAction.KEEP)
            await trials.trial('w-d', minute=2, action=ObservedAction.STANDALONE_WITH_PREVIEW)
        finally:
            await store.close()

    asyncio.run(build())
    config = cli.load_config(str(ws.config_path))
    sweep = expected_adjudicator(config)
    ws.link_heal().run([
        SweptLink(child_id=f'mem-{key}', parent_id='mem-parent-1', child_text=tagged(CHILD_TEXT, key),
                  parent_text=PARENT_TEXT, verdict=Verdict.SAME, model=sweep.model,
                  prompt_sha256=sweep.prompt_sha256)
        for key in ('w-a', 'w-d')
    ])


def cli_now(hours: float) -> datetime:
    return datetime.now(UTC) + timedelta(hours=hours)


class TestPreflight:
    def test_every_check_passes_over_synthetic_pairs_and_clears_a_latch(self, ws, capsys):
        ws.write_config(**ROUTED)
        ws.link_heal().run([])
        audit = ws.audit()
        for _ in range(5):
            audit.record_fault(ReaderId.OPUS, ReaderFault.TRANSPORT, retry_after=None, at=cli_now(0))
        assert audit.route_health(ReaderId.OPUS, at=cli_now(0)).state is RouteState.LATCHED
        audit.close()

        code, report = ws.main(
            'preflight', capsys=capsys,
            renderer=RendererCommand(
                argv=(sys.executable, '-m', RECORDED_RECALL_MODULE), env=workspace_child_env(),
                timeout=60.0, renderer_version=1,
            ),
        )

        assert code == 0, report
        assert report['passed'] is True
        checks = {check['check']: check for check in report['checks']}
        for reader in ('opus', 'astra'):
            for question in ('membership', 'harm', 'rendered'):
                assert checks[f'{reader}:{question}']['passed'] is True, checks[f'{reader}:{question}']
        assert checks['renderer']['passed'] is True and checks['link_heal_ledger']['passed'] is True
        assert sorted(ws.opus.questions()) == ['harm', 'membership', 'rendered']
        assert sorted(ws.astra.questions()) == ['harm', 'membership', 'rendered']
        for request in (*ws.opus.requests, *ws.astra.requests):
            assert CHILD_TEXT[:30] not in request['user'], 'preflight sends synthetic pairs, never fixture or store text'
        [rendered] = [r for r in ws.opus.requests if r['question'] == 'rendered']
        assert 'Related note (separate record)' in rendered['user'], 'asked on the real δ2 rendering'
        audit = ws.audit()
        try:
            assert audit.route_health(ReaderId.OPUS, at=cli_now(0)).state is RouteState.OPEN
        finally:
            audit.close()

    @pytest.mark.defect('followup:14599:esc-14599-1-defects')
    def test_each_reader_call_is_charged_to_the_daily_budget(self, ws, capsys):
        ws.write_config(**ROUTED)
        ws.link_heal().run([])

        code, report = ws.main('preflight', capsys=capsys, clock=lambda: PREFLIGHT_AT)

        assert code == 0, report
        asked = len(ws.opus.requests) + len(ws.astra.requests)
        assert asked == 6
        audit = ws.audit()
        try:
            assert audit.calls_left(PREFLIGHT_AT) == TriageAuditConfig().daily_call_cap - asked
        finally:
            audit.close()

    @pytest.mark.defect('followup:14599:esc-14599-1-defects')
    def test_a_cap_spent_mid_preflight_refuses_the_remaining_reader_checks_by_name(self, ws, capsys):
        ws.write_config(**ROUTED, daily_call_cap=4)
        ws.link_heal().run([])

        code, report = ws.main('preflight', capsys=capsys, clock=lambda: PREFLIGHT_AT)

        assert code != 0
        assert len(ws.opus.requests) + len(ws.astra.requests) == 4
        failed = [check for check in report['checks'] if not check['passed']]
        assert len(failed) == 2, failed
        for check in failed:
            reader, _, question = check['check'].partition(':')
            assert reader in {r.value for r in ReaderId} and question, check
            assert check['detail'] == RunOutcome.BUDGET_EXHAUSTED.value == 'budget_exhausted'

    @pytest.mark.defect('followup:14599:esc-14599-1-defects')
    def test_a_spent_cap_asks_nothing_and_keeps_a_latched_route_latched(self, ws, capsys):
        ws.write_config(**ROUTED, daily_call_cap=3)
        ws.link_heal().run([])
        config = TriageAuditConfig(daily_call_cap=3)
        audit = AuditLedger(ledger_path(ws.data_dir), config=config)
        try:
            for _ in range(3):
                assert audit.charge_call(ReaderId.ASTRA, at=PREFLIGHT_AT)
            for _ in range(config.latch_after_failures):
                audit.record_fault(ReaderId.OPUS, ReaderFault.TRANSPORT, retry_after=None, at=PREFLIGHT_AT)
            assert audit.route_health(ReaderId.OPUS, at=PREFLIGHT_AT).state is RouteState.LATCHED
        finally:
            audit.close()

        code, report = ws.main('preflight', capsys=capsys, clock=lambda: PREFLIGHT_AT)

        assert code != 0
        assert ws.opus.requests == [] and ws.astra.requests == []
        checks = {check['check']: check for check in report['checks']}
        for reader in ('opus', 'astra'):
            for question in ('membership', 'harm', 'rendered'):
                check = checks[f'{reader}:{question}']
                assert (check['passed'], check['detail']) == (False, 'budget_exhausted'), check
        audit = ws.audit()
        try:
            assert audit.route_health(ReaderId.OPUS, at=PREFLIGHT_AT).state is RouteState.LATCHED
        finally:
            audit.close()

    def test_a_missing_credential_names_the_routes_check(self, ws, capsys):
        ws.write_config(**ROUTED)
        ws.link_heal().run([])

        code, report = ws.main('preflight', capsys=capsys, environ={OPUS_KEY_ENV: 'k'})

        assert code != 0
        failed = [check for check in report['checks'] if not check['passed']]
        assert [check['check'] for check in failed] == ['routes']
        assert ASTRA_KEY_ENV in failed[0]['detail']
        assert ws.opus.requests == [] and ws.astra.requests == []

    def test_a_non_loopback_opus_endpoint_names_the_config_check(self, ws, capsys):
        ws.write_config(**{**ROUTED, 'opus': {'base_url': 'https://api.example.com', 'api_key_env': OPUS_KEY_ENV}})

        code, report = ws.main('preflight', capsys=capsys)

        assert code != 0
        assert report['checks'][0]['check'] == 'config' and report['checks'][0]['passed'] is False
        assert 'loopback' in report['checks'][0]['detail']

    def test_an_outdated_link_heal_ledger_names_its_check(self, ws, capsys):
        ws.write_config(**ROUTED)
        path = ws.data_dir / LEDGER_FILENAME
        LinkHealLedger(path).close()
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute('ALTER TABLE runs DROP COLUMN projects_json')

        code, report = ws.main('preflight', capsys=capsys)

        assert code != 0
        failed = {check['check'] for check in report['checks'] if not check['passed']}
        assert failed == {'link_heal_ledger'}

    def test_a_renderer_witness_mismatch_names_the_renderer_check(self, ws, capsys):
        ws.write_config(**ROUTED)
        ws.link_heal().run([])

        code, report = ws.main('preflight', capsys=capsys, renderer=fast_renderer(version=9))

        assert code != 0
        checks = {check['check']: check for check in report['checks']}
        assert checks['renderer']['passed'] is False
        assert 'witness_mismatch' in checks['renderer']['detail']


class TestRun:
    def test_the_shipped_defaults_are_disabled_with_a_heartbeat_and_open_no_store(self, ws, capsys):
        code, report = ws.main('run', capsys=capsys)

        assert code == 0
        assert report['outcome'] == RunOutcome.DISABLED.value
        assert ws.opus.requests == [] and ws.astra.requests == []
        assert ws.stores is None, 'a disabled audit opens no READS service'
        audit = ws.audit()
        try:
            [heartbeat] = audit.last_runs(limit=5)
        finally:
            audit.close()
        assert heartbeat.outcome is RunOutcome.DISABLED and heartbeat.finished_at is not None

    def test_a_second_concurrent_run_names_the_holder_and_calls_nothing(self, ws, capsys):
        ws.write_config(**ROUTED)
        populate(ws)

        with RunLock(ws.data_dir / cli.LOCK_FILENAME):
            code, report = ws.main('run', capsys=capsys)

        assert code != 0
        assert 'pid' in report['holder']
        assert ws.opus.requests == [] and ws.astra.requests == []

    def test_an_enabled_run_asks_both_readers_and_reports_its_outcome(self, ws, capsys):
        ws.write_config(**ROUTED)
        populate(ws)

        code, report = ws.main('run', capsys=capsys)

        assert code == 0, report
        assert report['outcome'] == RunOutcome.COMPLETED.value
        assert report['counts']['calls'] == len(ws.opus.requests) + len(ws.astra.requests) == 10
        assert (ws.stores.opened_as, ws.stores.closes) == ([ServiceOpen.READS], 1)

    def test_a_reads_service_that_will_not_open_leaves_a_failed_heartbeat(self, ws, capsys):
        ws.write_config(**ROUTED)
        populate(ws)

        with pytest.raises(ConnectionError, match='FalkorDB is down'):
            ws.main('run', capsys=capsys, stores_factory=unreachable_stores)

        audit = ws.audit()
        try:
            [heartbeat] = audit.last_runs(limit=5)
        finally:
            audit.close()
        assert heartbeat.outcome is RunOutcome.FAILED
        assert ws.opus.requests == [] and ws.astra.requests == []


def arm_baseline(ws: Workspace) -> str:
    """Arm an epoch an hour ago, leave it in BASELINE and answer its id."""

    async def arm() -> str:
        store = store_at(ws.data_dir)
        await store.open()
        try:
            armed = await store.arm_epoch(ArmRequest(
                release_id='rel-baseline', policy_digest=expected_policy_digest(),
                expected_prior_epoch=None, at=cli_now(-1),
            ))
            assert armed.state is not None, armed.refusal
            return armed.state.epoch_id
        finally:
            await store.close()

    return asyncio.run(arm())


UNPROVEN = {'opus': None, 'astra': None}
EMPTY_QUEUE = {'due': 0, 'overdue': 0, 'gaps': {}, 'faults': {}, 'exhausted': 0, 'withdrawn': 0}


class TestBaseline:
    """A BASELINE epoch: a run proves the readers, status shows the proofs, and no other command records one."""

    def test_a_run_proves_both_readers_and_status_shows_when(self, ws, capsys):
        ws.write_config(**ROUTED)
        epoch_id = arm_baseline(ws)
        _, before = ws.main('status', capsys=capsys)
        assert (before['epoch_id'], before['reader_proofs']) == (epoch_id, UNPROVEN)

        code, report = ws.main('run', capsys=capsys, clock=lambda: PREFLIGHT_AT)

        assert (code, report['outcome'], report['epoch_id']) == (0, 'completed', epoch_id), report
        assert report['counts']['proven'] == 2
        _, after = ws.main('status', capsys=capsys)
        assert after['epoch_id'] == epoch_id
        assert after['reader_proofs'] == {'opus': PREFLIGHT_AT.isoformat(), 'astra': PREFLIGHT_AT.isoformat()}
        assert after['queue'] == EMPTY_QUEUE

    def test_a_run_needs_no_reads_service(self, ws, capsys):
        ws.write_config(**ROUTED)
        arm_baseline(ws)

        code, report = ws.main('run', capsys=capsys, stores_factory=unreachable_stores)

        assert (code, report['outcome'], report['counts']['proven']) == (0, 'completed', 2), report

    def test_preflight_passes_but_records_no_proof(self, ws, capsys):
        ws.write_config(**ROUTED)
        ws.link_heal().run([])
        arm_baseline(ws)

        code, report = ws.main('preflight', capsys=capsys)

        assert (code, report['passed']) == (0, True), report
        assert ws.main('status', capsys=capsys)[1]['reader_proofs'] == UNPROVEN

    def test_snapshot_refuses_because_a_baselines_separations_are_not_audited(self, ws, capsys):
        ws.write_config(**ROUTED)
        arm_baseline(ws)

        code, report = ws.main('snapshot', capsys=capsys)

        assert (code, report) == (cli.EXIT_REFUSED, {'refusal': 'no_live_epoch'})


class TestStatus:
    def test_status_reports_heartbeats_routes_budget_and_queue_without_a_route(self, ws, capsys):
        ws.write_config(**ROUTED)
        populate(ws)
        ws.main('run', capsys=capsys)
        audit = ws.audit()
        audit.begin_run('crashed-run', at=cli_now(0))
        audit.close()
        asked = (len(ws.opus.requests), len(ws.astra.requests))

        code, report = ws.main('status', capsys=capsys, environ={})

        assert code == 0
        assert (len(ws.opus.requests), len(ws.astra.requests)) == asked
        assert report['runs'][0]['run_id'] == 'crashed-run' and report['runs'][0]['unfinished'] is True
        assert report['runs'][1]['outcome'] == 'completed'
        assert report['routes'] == {'opus': 'open', 'astra': 'open'}
        assert report['calls_used_today'] == 10
        assert report['queue']['due'] == 0 and report['queue']['overdue'] == 0
        assert report['queue']['gaps'] == {}

    def test_status_works_before_any_run(self, ws, capsys):
        code, report = ws.main('status', capsys=capsys)

        assert code == 0
        assert report['runs'] == [] and report['epoch_id'] is None
        assert report['queue'] == EMPTY_QUEUE
        assert report['reader_proofs'] == UNPROVEN


class TestSnapshot:
    def test_snapshot_prints_the_live_epochs_text_free_snapshot(self, ws, capsys):
        ws.write_config(**ROUTED)
        populate(ws)
        ws.main('run', capsys=capsys)

        code, report = ws.main('snapshot', capsys=capsys)

        assert code == 0
        text = json.dumps(report)
        for needle in (PARENT_TEXT[:40], CHILD_TEXT[:40], 'keyctl'):
            assert needle not in text
        assert report['policy_digest'] == expected_policy_digest()
        assert {op['write_key'] for op in report['ops']} == {'w-a', 'w-d'}
        assert report['decisive'] is True, report['refusals']

    def test_snapshot_without_a_live_epoch_refuses(self, ws, capsys):
        code, report = ws.main('snapshot', capsys=capsys)

        assert code != 0
        assert report['refusal'] == 'no_live_epoch'

    def test_a_store_that_fails_mid_read_gives_a_refused_snapshot_not_a_traceback(self, ws, capsys):
        ws.write_config(**ROUTED)
        populate(ws)
        open_deps = ws.factory()

        @contextlib.asynccontextmanager
        async def busy_deps(config_path):
            async with open_deps(config_path) as deps:
                busy = BusyTrials.in_data_dir(deps.data_dir, replay_window=REPLAY_WINDOW)
                await busy.open()
                try:
                    yield dataclasses.replace(deps, store=busy)
                finally:
                    await busy.close()

        code = cli.main(['snapshot', '--config', str(ws.config_path)], deps_factory=busy_deps)
        report = json.loads(capsys.readouterr().out)

        assert code == cli.EXIT_OK
        assert 'store_unavailable' in report['refusals']
        assert report['decisive'] is False
        assert report['membership'] is None
        assert report['ops'] == []

    @pytest.mark.timing(reason="the snapshot's wall bound expiring is the behaviour under test")
    def test_a_sibling_read_that_outlives_the_run_deadline_refuses_the_snapshot(self, ws, capsys):
        ws.write_config(**ROUTED, run_deadline_seconds=0.2)
        populate(ws)

        async def stalled(*args, **kwargs):
            # Long past the 0.2 s bound, but finite: without the bound the test fails rather than hangs.
            await asyncio.sleep(10)
            return 0

        ws.service.count_memories_by_metadata = AsyncMock(side_effect=stalled)

        code, report = ws.main('snapshot', capsys=capsys)

        assert code == cli.EXIT_REFUSED
        assert report == {'refusal': 'deadline', 'deadline_seconds': 0.2}


class BusyTrials(TriageStore):
    """The rollout store, busy whenever its settled trials are read; the live epoch is still found."""

    async def evaluated_trials(
        self, epoch_id: str, *, after: EvaluatedCursor | None = None, limit: int,
    ) -> tuple[EvaluatedTrial, ...]:
        raise TriageStoreUnavailable(UnavailableReason.BUSY, 'evaluated_trials')


def test_the_script_obtains_its_service_only_through_maintenance_stores():
    source = SCRIPT_PATH.read_text()
    assert 'maintenance_stores' in source and 'ServiceOpen.READS' in source
    assert 'MemoryService(' not in source
