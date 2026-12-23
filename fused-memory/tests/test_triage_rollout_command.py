"""The write-triage rollout operator command (PRD plans/write-triage-shadow-prd.md §§5–6, leaf η).

``scripts/triage_rollout.py`` is loaded by path and driven through
``main(argv, deps_factory=...)`` with no server and no worker running. The
factory is the script's own ``open_deps`` with only its clock bound. Everything
else is real: the config file it loads, the evidence store, the control store
and the audit ledger under a temporary data dir, and the escalation queue under
the temporary operator project root.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from _fm_helpers import load_script_module
from _triage_controller_fixtures import held_write_lock
from shared.project_layout import escalation_queue_dir

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.maintenance.triage_rollout_status import STATUS_VERSION
from fused_memory.middleware import _folded_escalation
from fused_memory.server.triage_alerts import CONTROL_STORE_ANCHOR, fault_alert_key, stop_alert_key
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST
from fused_memory.server.triage_freeze import current_freeze
from fused_memory.services.triage_control_store import CONTROL_FILENAME, TriageControlStore
from fused_memory.services.triage_controls import AlertKind, ControlFault, Pulse, StopReason
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    FrozenReport,
    Phase,
    TransitionCause,
    TransitionRequest,
)
from fused_memory.services.triage_store import STORE_FILENAME, TriageStore

# Medium: real sqlite stores and a real escalation queue under tmp_path.
pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPT_PATH = Path(__file__).resolve().parents[1] / 'scripts' / 'triage_rollout.py'
cli = load_script_module(SCRIPT_PATH, mod_name='triage_rollout_cli')

T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
PROJECT = 'proj-rollout'
FIRST_RELEASE = 'write-triage-v0'
RELEASE = 'write-triage-v1'
REPLAY_WINDOW = timedelta(hours=1)

EXIT_OK, EXIT_REFUSED, EXIT_UNREADABLE = 0, 1, 3

_needs_escalation = pytest.mark.skipif(
    not _folded_escalation.HAS_ESCALATION, reason='escalation package unavailable (minimal env)',
)


class Workspace:
    """A temporary data dir and operator root, the config file the script reads, and a settable clock."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.data_dir = root / 'data'
        self.data_dir.mkdir()
        self.config_path = root / 'fused-memory.yaml'
        self.now = T0
        self.write_config()

    def write_config(self, triage_audit: Mapping[str, Any] | None = None, **triage_rollout: Any) -> None:
        written: dict[str, Any] = {
            'reconciliation': {'data_dir': str(self.data_dir)},
            'write_triage': {'enabled': True},
            'link_heal': {'projects': [PROJECT]},
            'triage_rollout': {'operator_project_root': str(self.root), **triage_rollout},
        }
        if triage_audit is not None:
            written['triage_audit'] = dict(triage_audit)
        self.config_path.write_text(yaml.safe_dump(written))

    def main(self, *args: str, capsys) -> tuple[int, Any]:
        factory = partial(cli.open_deps, clock=lambda: self.now)
        code = cli.main([*args, '--config', str(self.config_path)], deps_factory=factory)
        out = capsys.readouterr().out
        return code, json.loads(out) if out.strip() else None

    @asynccontextmanager
    async def stores(self) -> AsyncIterator[tuple[TriageStore, TriageControlStore]]:
        """The two stores, opened for a test's own reads and writes and closed before the command runs."""
        store = TriageStore.in_data_dir(self.data_dir, replay_window=REPLAY_WINDOW)
        control = TriageControlStore.in_data_dir(self.data_dir)
        await store.open()
        await control.open()
        try:
            yield store, control
        finally:
            await control.close()
            await store.close()

    def read(self, reader):
        """``reader(store, control)``'s answer, read over freshly opened stores."""

        async def go():
            async with self.stores() as (store, control):
                return await reader(store, control)

        return asyncio.run(go())

    def arm(
        self, *, to: Phase = Phase.SHADOW, release_id: str = FIRST_RELEASE, expected_prior: str | None = None,
    ) -> EpochState:
        """Arm an epoch from *release_id* and promote it to *to*, each move by β's CAS."""

        async def go(store: TriageStore, _control: TriageControlStore) -> EpochState:
            armed = await store.arm_epoch(ArmRequest(
                release_id=release_id, policy_digest=CANDIDATE_POLICY_DIGEST,
                expected_prior_epoch=expected_prior, at=self.now,
            ))
            assert armed.state is not None, armed.refusal
            state = armed.state
            for index, phase in enumerate((Phase.SHADOW, Phase.CANARY, Phase.FULL)):
                if state.phase is to:
                    break
                moved = await store.transition(TransitionRequest(
                    epoch_id=state.epoch_id, expected_version=state.version, target=phase,
                    cause=TransitionCause.PROMOTED, at=self.now + timedelta(minutes=index + 1),
                    report=FrozenReport(f'report-{phase.value}-{state.epoch_id[:8]}', {'d_points': 3.4}),
                ))
                assert moved.state is not None, moved.refusal
                state = moved.state
            return state

        return self.read(go)

    def corrupt_evidence_store(self) -> None:
        self._corrupt(self.data_dir / STORE_FILENAME)

    def corrupt_control_store(self) -> None:
        self._corrupt(self.data_dir / CONTROL_FILENAME)

    @staticmethod
    def _corrupt(path: Path) -> None:
        """Leave a private sqlite file of a schema version no store of ours knows at *path*."""
        path.touch(mode=0o600)
        with sqlite3.connect(path) as conn:
            conn.execute('PRAGMA user_version = 99')
            conn.execute('CREATE TABLE unrelated (x)')

    def filed(self) -> list[dict]:
        return [json.loads(path.read_text()) for path in sorted(escalation_queue_dir(self.root).glob('esc-*.json'))]

    def records(self, task_id: str) -> list[dict]:
        """Every escalation record filed under *task_id*, the archive a resolve moves one to included."""
        from escalation.queue import EscalationQueue

        queue = EscalationQueue(escalation_queue_dir(self.root))
        return [esc.to_dict() for esc in queue.get_by_task(task_id)]


@pytest.fixture
def ws(tmp_path: Path) -> Workspace:
    return Workspace(tmp_path)


def _findings(record: dict) -> list[str]:
    return [finding['finding'] for finding in record['findings']]


class TestStatus:
    def test_prints_the_durable_record_with_no_worker_running(self, ws, capsys):
        state = ws.arm(to=Phase.SHADOW)

        code, record = ws.main('status', capsys=capsys)

        assert code == EXIT_OK, record
        assert record['status_version'] == STATUS_VERSION
        assert record['epoch']['epoch_id'] == state.epoch_id
        assert record['epoch']['phase'] == 'shadow'
        assert 'worker_stale' in _findings(record), 'no worker beats, and the command still answers'

    def test_the_shipped_config_is_inert(self, ws, capsys):
        code, record = ws.main('status', capsys=capsys)

        assert code == EXIT_OK, record
        assert record['enabled'] is False
        assert _findings(record) == ['inert']

    def test_an_unreadable_store_is_named_and_exits_3(self, ws, capsys):
        ws.corrupt_evidence_store()

        code, record = ws.main('status', capsys=capsys)

        assert code == EXIT_UNREADABLE, record
        assert record['unavailable'] == ['write_triage']
        assert 'store_unavailable' in _findings(record)


class TestReport:
    def test_prints_the_frozen_metrics(self, ws, capsys):
        state = ws.arm(to=Phase.SHADOW)
        report_id = f'report-shadow-{state.epoch_id[:8]}'

        code, record = ws.main('report', report_id, capsys=capsys)

        assert code == EXIT_OK, record
        assert record['report_id'] == report_id
        assert record['metrics'] == {'d_points': 3.4}
        assert record['remediation_count'] == 0

    def test_an_unknown_report_is_refused(self, ws, capsys):
        code, record = ws.main('report', 'report-nowhere', capsys=capsys)

        assert code == EXIT_REFUSED
        assert record['refusal'] == 'unknown_report'

    def test_an_unreadable_evidence_store_exits_3(self, ws, capsys):
        ws.corrupt_evidence_store()

        code, record = ws.main('report', 'report-anything', capsys=capsys)

        assert code == EXIT_UNREADABLE
        assert record['refusal'] == 'store_unavailable'
        assert record['store'] == 'write_triage'


class TestStop:
    def test_latches_the_flag_stops_the_epoch_and_enqueues_one_alert(self, ws, capsys):
        state = ws.arm(to=Phase.CANARY)

        code, record = ws.main('stop', '--epoch', state.epoch_id, '--reason', 'operator', capsys=capsys)

        assert code == EXIT_OK, record
        assert record['latched'] is True and record['epoch_stopped'] is True
        report_id = record['report_id']

        async def after(store: TriageStore, control: TriageControlStore):
            return (
                await control.stop_flag(), await store.current_epoch(), await store.transitions(state.epoch_id),
                await control.alerts(limit=8), await store.report(report_id),
            )

        flag, epoch, history, alerts, report = ws.read(after)
        assert flag is not None and flag.epoch_id == state.epoch_id
        assert flag.reason is StopReason.OPERATOR and flag.cause is TransitionCause.OPERATOR_STOP
        assert flag.report_id == report_id
        assert epoch is not None and epoch.phase is Phase.STOPPED
        assert history[-1].cause is TransitionCause.OPERATOR_STOP and history[-1].report_id == report_id
        assert report is not None
        assert [(alert.dedup_key, alert.kind, alert.epoch_id, alert.report_id) for alert in alerts] == [
            (stop_alert_key(state.epoch_id, report_id), AlertKind.STOP, state.epoch_id, report_id),
        ]

    def test_a_second_stop_is_refused_and_writes_nothing(self, ws, capsys):
        state = ws.arm(to=Phase.SHADOW)
        assert ws.main('stop', '--epoch', state.epoch_id, capsys=capsys)[0] == EXIT_OK
        ws.now += timedelta(minutes=5)

        code, record = ws.main('stop', '--epoch', state.epoch_id, '--reason', 'operator', capsys=capsys)

        assert code == EXIT_REFUSED, record
        assert record['refusal'] == 'illegal_edge'
        assert record['already_latched'] is True
        alerts = ws.read(lambda _store, control: control.alerts(limit=8))
        assert len(alerts) == 1

    def test_a_stale_epoch_id_is_refused_and_writes_nothing(self, ws, capsys):
        state = ws.arm(to=Phase.SHADOW)

        code, record = ws.main('stop', '--epoch', 'not-the-epoch', capsys=capsys)

        assert code == EXIT_REFUSED, record
        assert record['refusal'] == 'stale_epoch'

        async def after(store: TriageStore, control: TriageControlStore):
            return await control.stop_flag(), await store.current_epoch(), await control.alerts(limit=8)

        flag, epoch, alerts = ws.read(after)
        assert flag is None and alerts == ()
        assert epoch == state

    def test_a_reason_other_than_operator_is_refused_at_the_boundary(self, ws, capsys):
        state = ws.arm(to=Phase.SHADOW)

        with pytest.raises(SystemExit) as exited:
            ws.main('stop', '--epoch', state.epoch_id, '--reason', 'gates', capsys=capsys)

        assert exited.value.code == 2
        assert ws.read(lambda _store, control: control.stop_flag()) is None

    def test_with_the_evidence_store_unreadable_the_independent_flag_still_latches(self, ws, capsys):
        ws.corrupt_evidence_store()

        code, record = ws.main('stop', '--epoch', 'epoch-unseen', capsys=capsys)

        assert code == EXIT_UNREADABLE, record
        assert record['latched'] is True and record['epoch_stopped'] is False
        # The evidence store cannot open, so the control store is read on its own.
        control = TriageControlStore.in_data_dir(ws.data_dir)

        async def read_flag():
            await control.open()
            try:
                return await control.stop_flag()
            finally:
                await control.close()

        standing = asyncio.run(read_flag())
        assert standing is not None and standing.epoch_id == 'epoch-unseen'


class TestRearm:
    def _stopped(self, ws, capsys) -> EpochState:
        state = ws.arm(to=Phase.CANARY)
        ws.read(lambda _store, control: control.latch_fault(ControlFault.SATURATION, state.epoch_id, at=ws.now))
        assert ws.main('stop', '--epoch', state.epoch_id, capsys=capsys)[0] == EXIT_OK
        ws.now += timedelta(hours=1)
        return state

    def _rearm(self, ws, capsys, expected: str, *, release: str = RELEASE, digest: str = CANDIDATE_POLICY_DIGEST):
        return ws.main(
            'rearm', '--expected-epoch', expected, '--release', release, '--policy-digest', digest, capsys=capsys,
        )

    def test_arms_a_fresh_baseline_with_its_freeze_and_leaves_the_old_epoch_as_history(self, ws, capsys):
        old = self._stopped(ws, capsys)

        code, record = self._rearm(ws, capsys, old.epoch_id)

        assert code == EXIT_OK, record
        fresh_id = record['epoch_id']
        assert fresh_id != old.epoch_id
        assert record['phase'] == 'baseline' and record['release_id'] == RELEASE
        assert record['project_scope'] == [PROJECT]

        async def after(store: TriageStore, control: TriageControlStore):
            return (
                await store.current_epoch(), await control.freeze(fresh_id), await control.stop_flag(),
                await control.faults(old.epoch_id), await control.faults(fresh_id),
                await store.transitions(old.epoch_id),
            )

        epoch, freeze, flag, old_faults, fresh_faults, old_history = ws.read(after)
        assert epoch is not None
        assert (epoch.epoch_id, epoch.phase, epoch.version, epoch.release_id) == (
            fresh_id, Phase.BASELINE, 1, RELEASE,
        )
        assert epoch.policy_digest == CANDIDATE_POLICY_DIGEST
        config = cli.load_config(str(ws.config_path))
        # The triage settings resolvers read memory_service.config only, so a config view stands in for the service.
        assert freeze == current_freeze(config, SimpleNamespace(config=config), project_scope={PROJECT})
        assert flag is None, 'the rearm cleared the stop it named'
        assert [record.fault for record in old_faults] == [ControlFault.SATURATION], 'kept as history'
        assert old_history[-1].to_phase is Phase.STOPPED
        assert fresh_faults == (), 'the new epoch starts clean'

        code, status = ws.main('status', capsys=capsys)
        assert status['epoch']['epoch_id'] == fresh_id
        assert status['stop'] is None and status['faults'] == []

    @pytest.mark.parametrize('case', ['consumed_release', 'live_epoch', 'stale_expectation', 'wrong_digest'])
    def test_a_refused_rearm_writes_nothing(self, ws, capsys, case):
        if case == 'live_epoch':
            live = ws.arm(to=Phase.SHADOW)
            expected, kwargs, refusal = live.epoch_id, {}, 'epoch_live'
        else:
            stopped = self._stopped(ws, capsys)
            expected, kwargs, refusal = {
                'consumed_release': (stopped.epoch_id, {'release': FIRST_RELEASE}, 'release_consumed'),
                'stale_expectation': ('epoch-not-latest', {}, 'stale_epoch'),
                'wrong_digest': (stopped.epoch_id, {'digest': '0' * 64}, 'policy_digest_mismatch'),
            }[case]

        async def snapshot(store: TriageStore, control: TriageControlStore):
            epoch = await store.current_epoch()
            return epoch, await control.stop_flag(), await control.alerts(limit=8)

        before = ws.read(snapshot)

        code, record = self._rearm(ws, capsys, expected, **kwargs)

        assert code == EXIT_REFUSED, record
        assert record['refusal'] == refusal
        assert ws.read(snapshot) == before
        if case != 'consumed_release' and case != 'live_epoch':
            # Nothing was consumed: the same release still arms once the expectation is right.
            assert self._rearm(ws, capsys, before[0].epoch_id)[0] == EXIT_OK

    def test_the_release_and_the_policy_digest_are_required(self, ws, capsys):
        old = self._stopped(ws, capsys)

        with pytest.raises(SystemExit) as exited:
            ws.main('rearm', '--expected-epoch', old.epoch_id, '--release', RELEASE, capsys=capsys)

        assert exited.value.code == 2


class TestRemediation:
    def test_prints_the_restricted_ids_bounded(self, ws, capsys):
        ws.read(lambda _store, control: control.record_remediation('report-x', ['op-3', 'op-1', 'op-2'], at=T0))

        code, record = ws.main('remediation', 'report-x', '--limit', '2', capsys=capsys)

        assert code == EXIT_OK, record
        assert record == {'report_id': 'report-x', 'count': 3, 'op_ids': ['op-1', 'op-2'], 'truncated': True}

    def test_an_unknown_report_is_refused(self, ws, capsys):
        code, record = ws.main('remediation', 'report-nowhere', capsys=capsys)

        assert code == EXIT_REFUSED
        assert record['refusal'] == 'unknown_report'

    @pytest.mark.parametrize('limit', ['0', '257'])
    def test_the_limit_is_bounded_at_the_boundary(self, ws, capsys, limit):
        with pytest.raises(SystemExit) as exited:
            ws.main('remediation', 'report-x', '--limit', limit, capsys=capsys)

        assert exited.value.code == 2


class TestWatch:
    def test_records_the_renderer_beat_and_first_sighting_and_prints_versioned_findings(self, ws, capsys):
        ws.write_config(release_id=RELEASE)

        code, record = ws.main(
            'watch', '--renderer', 'orchestrator@a.service=1', '--renderer', 'reify=absent', capsys=capsys,
        )

        assert code == EXIT_OK, record
        assert record['status_version'] == STATUS_VERSION
        assert _findings(record) == ['awaiting_deployment']
        assert record['audit_due'] is False
        assert record['audit_deadline_seconds'] == TriageAuditConfig().run_deadline_seconds

        async def after(_store, control: TriageControlStore):
            return (await control.beats()).get(Pulse.RENDERERS), await control.release_first_seen(RELEASE)

        beat, first_seen = ws.read(after)
        assert beat is not None and beat.at == T0
        assert dict(beat.detail['units']) == {'orchestrator@a.service': 'current', 'reify': 'absent'}
        assert first_seen == T0

        ws.now = T0 + timedelta(hours=1)
        ws.main('watch', capsys=capsys)
        assert ws.read(after)[1] == T0, 'the first sighting never slides'

    def test_the_verdict_is_judged_against_the_configured_renderer_version(self, ws, capsys):
        ws.write_config(triage_audit={'renderer_version': 2})

        code, record = ws.main('watch', '--renderer', 'a=1', '--renderer', 'b=2', capsys=capsys)

        assert code == EXIT_OK, record
        assert record['required_renderer_version'] == 2
        beat = ws.read(lambda _store, control: control.beats())[Pulse.RENDERERS]
        assert dict(beat.detail['units']) == {'a': 'outdated', 'b': 'current'}

    @pytest.mark.parametrize('renderer', [
        'reify=bogus', 'reify', '=current', 'reify=current', 'reify=outdated', 'reify=-1', 'reify=1.5',
    ])
    def test_an_unparseable_or_judged_renderer_witness_is_refused_at_the_boundary(self, ws, capsys, renderer):
        with pytest.raises(SystemExit) as exited:
            ws.main('watch', '--renderer', renderer, capsys=capsys)

        assert exited.value.code == 2

    @_needs_escalation
    def test_commissioning_overdue_alerts_once_and_is_delivered_once(self, ws, capsys):
        ws.write_config(release_id=RELEASE, commissioning_deadline_hours=12)
        assert _findings(ws.main('watch', capsys=capsys)[1]) == ['awaiting_deployment']

        ws.now = T0 + timedelta(hours=13)
        code, record = ws.main('watch', capsys=capsys)

        assert code == EXIT_OK, record
        assert _findings(record) == ['commissioning_overdue']
        [alert] = ws.read(lambda _store, control: control.alerts(limit=8))
        assert alert.kind is AlertKind.WATCH
        assert alert.attempts == 1 and alert.delivered_at == ws.now
        assert [filed['id'] for filed in ws.filed()] == [alert.escalation_id]

        ws.now += timedelta(minutes=5)
        ws.main('watch', capsys=capsys)
        assert len(ws.read(lambda _store, control: control.alerts(limit=8))) == 1, 'one alert per incident'
        assert len(ws.filed()) == 1

    def test_never_transitions_stops_or_touches_an_override(self, ws, capsys):
        ws.write_config(enabled=True, release_id=FIRST_RELEASE)
        state = ws.arm(to=Phase.CANARY)
        ws.now = T0 + timedelta(hours=2)

        code, record = ws.main('watch', '--renderer', 'reify=0', capsys=capsys)

        assert code == EXIT_OK, record
        assert 'worker_stale' in _findings(record)

        async def after(store: TriageStore, control: TriageControlStore):
            return (
                await store.current_epoch(), await store.transitions(state.epoch_id),
                await control.stop_flag(), await control.faults(state.epoch_id), await control.alerts(limit=8),
            )

        epoch, history, flag, faults, alerts = ws.read(after)
        assert epoch == state
        assert [change.to_phase for change in history] == [Phase.BASELINE, Phase.SHADOW, Phase.CANARY]
        assert flag is None and faults == ()
        assert [alert.kind for alert in alerts] == [AlertKind.WATCH]

    @_needs_escalation
    def test_delivers_an_alert_the_controller_left_with_the_worker_down(self, ws, capsys):
        ws.read(lambda _store, control: control.enqueue_alert(
            stop_alert_key('epoch-1', 'report-1'), AlertKind.STOP, 'epoch-1', 'report-1', at=T0,
        ))

        ws.main('watch', capsys=capsys)

        [alert] = ws.read(lambda _store, control: control.alerts(limit=8))
        assert alert.attempts == 1 and alert.escalation_id is not None
        assert [filed['id'] for filed in ws.filed()] == [alert.escalation_id]

    def test_a_latched_fault_shares_the_controllers_alert(self, ws, capsys):
        ws.write_config(enabled=True, release_id=FIRST_RELEASE)
        state = ws.arm(to=Phase.SHADOW)

        async def fault(_store, control: TriageControlStore):
            await control.latch_fault(ControlFault.DRIFT, state.epoch_id, at=T0)
            await control.enqueue_alert(
                fault_alert_key(state.epoch_id, ControlFault.DRIFT), AlertKind.FAULT, state.epoch_id, None, at=T0,
            )

        ws.read(fault)

        code, record = ws.main('watch', capsys=capsys)

        assert 'faulted' in _findings(record)
        alerts = ws.read(lambda _store, control: control.alerts(limit=8))
        assert [alert.dedup_key for alert in alerts if alert.kind is AlertKind.FAULT] == [
            fault_alert_key(state.epoch_id, ControlFault.DRIFT),
        ]

    def test_a_cleared_finding_resolves_its_alert_and_a_recurrence_alerts_again(self, ws, capsys):
        ws.write_config(enabled=True, release_id=FIRST_RELEASE)
        state = ws.arm(to=Phase.SHADOW)
        ws.now = T0 + timedelta(hours=1)
        ws.main('watch', capsys=capsys)

        async def alive(_store, control: TriageControlStore):
            await control.beat(Pulse.WORKER, at=ws.now, detail={'ticks': 1})
            await control.beat(Pulse.PRODUCER, at=ws.now, detail={'running': True, 'attempts': 1})

        ws.now += timedelta(minutes=5)
        ws.read(alive)
        code, record = ws.main('watch', capsys=capsys)
        assert 'worker_stale' not in _findings(record)

        def stale_alerts():
            alerts = ws.read(lambda _store, control: control.alerts(limit=8))
            return [alert for alert in alerts if alert.kind is AlertKind.WATCH and 'worker_stale' in alert.dedup_key]

        [first] = stale_alerts()
        assert first.resolved_at == ws.now, 'the incident ended'

        ws.now += timedelta(hours=1)
        ws.main('watch', capsys=capsys)
        alerts = stale_alerts()
        assert len(alerts) == 2, 'a recurrence is a new incident'
        assert len({alert.dedup_key for alert in alerts}) == 2
        assert state.epoch_id in alerts[0].dedup_key

    def test_an_unreadable_store_is_a_finding_and_exits_3(self, ws, capsys):
        ws.corrupt_evidence_store()

        code, record = ws.main('watch', capsys=capsys)

        assert code == EXIT_UNREADABLE, record
        assert 'store_unavailable' in _findings(record)

    def test_an_unreadable_evidence_store_is_alerted_through_the_outbox(self, ws, capsys):
        ws.corrupt_evidence_store()

        ws.main('watch', capsys=capsys)

        async def alerts():
            control = TriageControlStore.in_data_dir(ws.data_dir)
            await control.open()
            try:
                return await control.alerts(limit=8)
            finally:
                await control.close()

        assert [alert.kind for alert in asyncio.run(alerts())] == [AlertKind.WATCH]
        assert all(filed['task_id'] != CONTROL_STORE_ANCHOR for filed in ws.filed())

    @_needs_escalation
    def test_an_unreadable_control_store_is_escalated_directly_and_folds_across_watches(self, ws, capsys):
        """The outbox lives in the control store, so its loss is filed off the outbox, once per open record."""
        ws.write_config(enabled=True, release_id=FIRST_RELEASE)
        ws.arm(to=Phase.SHADOW)
        ws.corrupt_control_store()

        code, record = ws.main('watch', capsys=capsys)

        assert code == EXIT_UNREADABLE, record
        assert 'store_unavailable' in _findings(record)
        [filed] = ws.filed()
        assert filed['task_id'] == CONTROL_STORE_ANCHOR
        assert filed['category'] == 'write_triage_rollout_stop'
        assert filed['level'] == 1
        assert CONTROL_FILENAME in filed['detail']
        assert record['alerts']['control_store_escalation'] == filed['id']
        assert record['unavailable_reasons'] == {'write_triage_control': 'schema_mismatch'}
        assert 'reason=schema_mismatch' in filed['detail']
        assert 'move that store aside' in filed['detail']

        ws.now += timedelta(minutes=5)
        code, again = ws.main('watch', capsys=capsys)

        assert code == EXIT_UNREADABLE, again
        assert [record['id'] for record in ws.filed()] == [filed['id']], 'a later watch folds into the open record'
        assert again['alerts']['control_store_escalation'] == filed['id']

    @_needs_escalation
    def test_the_control_store_record_follows_its_reason_and_is_resolved_once_the_store_answers(self, ws, capsys):
        """A locked store is a transient, and moving it aside discards the stop flag, faults and freeze.

        Whether sqlite's busy wait or the store's own deadline ends the open
        first, the reason is transient and the advice the same. A record kept
        from that blip would advise against moving aside a store that later
        broke for good, so it is superseded; a watch that reads the store again
        resolves what is open.
        """
        ws.write_config(enabled=True, release_id=FIRST_RELEASE)
        ws.arm(to=Phase.SHADOW)
        with held_write_lock(ws.data_dir / CONTROL_FILENAME):
            code, record = ws.main('watch', capsys=capsys)

        assert code == EXIT_UNREADABLE, record
        reason = record['unavailable_reasons']['write_triage_control']
        assert reason in {'busy', 'timeout'}, record
        [transient] = ws.filed()
        assert transient['task_id'] == CONTROL_STORE_ANCHOR
        assert f'reason={reason}' in transient['detail']
        assert 'move that store aside' not in transient['detail']

        ws.corrupt_control_store()
        ws.now += timedelta(minutes=5)
        code, record = ws.main('watch', capsys=capsys)

        assert code == EXIT_UNREADABLE, record
        current = {filed['id']: filed for filed in ws.records(CONTROL_STORE_ANCHOR)}
        assert current[transient['id']]['status'] == 'resolved'
        [broken] = [filed for filed in current.values() if filed['status'] == 'pending']
        assert broken['task_id'] == CONTROL_STORE_ANCHOR
        assert 'reason=schema_mismatch' in broken['detail']
        assert 'move that store aside' in broken['detail']
        assert record['alerts']['control_store_escalation'] == broken['id']

        for path in ws.data_dir.glob(f'{CONTROL_FILENAME}*'):
            path.unlink()
        ws.now += timedelta(minutes=5)
        _code, healed = ws.main('watch', capsys=capsys)

        assert 'write_triage_control' not in healed['unavailable'], healed
        assert healed['alerts']['control_store_escalations_resolved'] == [broken['id']]
        assert {filed['status'] for filed in ws.records(CONTROL_STORE_ANCHOR)} == {'resolved'}
