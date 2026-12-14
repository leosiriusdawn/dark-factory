"""The verify-cache audit: attributing audit reds to consumed greens, the leak response, the kill switch (task 5655).

Fixtures are kept MODULE-LOCAL (not conftest.py) for the reason stated in
test_config_verify_admission_reload.py. conftest's autouse ``_isolate_orch_config``
pins ``ORCH_PROJECT_ROOT`` to ``tmp_path``, so a CLI fixture's project IS ``tmp_path``.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner
from escalation.categories import EscalationCategory
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.project_layout import escalation_queue_dir

from orchestrator.cli import main
from orchestrator.config import VerifyCacheConfig
from orchestrator.offline_lane_confirm import (
    Confirmed,
    ConfirmMode,
    Unconfirmable,
    UnconfirmableReason,
)
from orchestrator.verify_cache import audit, audit_hook, keys, policy, registry
from orchestrator.verify_cache.audit_nodes import LegNode, PytestNode
from orchestrator.verify_cache.audit_run import AUDIT_COMMAND
from orchestrator.verify_cache.modes import CacheMode
from orchestrator.verify_cache.status import render_status
from orchestrator.verify_evidence import Leg, UnitTier, per_test_unit_id

T0 = datetime(2026, 11, 14, 12, 0, tzinfo=UTC)
HEAD = 'a1' * 20
LATER_HEAD = 'b2' * 20

ALPHA_NODE = str(PytestNode('alpha', 'tests/test_a.py::t1'))
ALPHA_NODE_TWO = str(PytestNode('alpha', 'tests/test_a.py::t2'))
BETA_NODE = str(PytestNode('beta', 'tests/test_b.py::t1'))
GAMMA_NODE = str(PytestNode('gamma', 'tests/test_g.py::t1'))
GAMMA_NODE_TWO = str(PytestNode('gamma', 'tests/test_g.py::t2'))
SCRIPTS_NODE = str(PytestNode('tests/scripts', 'tests/scripts/test_s.py::t1'))
UNQUALIFIED_NODE = 'tests/test_a.py::t1'
ALPHA_LINT_NODE = str(LegNode('alpha', Leg.LINT))
ALPHA_TYPE_NODE = str(LegNode('alpha', Leg.TYPE))

_BOTH_ON = VerifyCacheConfig(task_mode=CacheMode.ON, merge_mode=CacheMode.ON)


def _key(module: str, leg: Leg = Leg.TEST) -> keys.UnitKey:
    """*module*'s *leg* key; each leg runs its own command, so each has its own spec."""
    spec = 's' if leg is Leg.TEST else f's-{leg}'
    return keys.UnitKey.of(
        f'module:{module}:{leg}', UnitTier.MODULE, spec, (('spec', spec), (f'tree:{module}', module[0] * 40)),
    )


KA, KB, KG = _key('alpha'), _key('beta'), _key('gamma')
KA_LINT = _key('alpha', Leg.LINT)


def _shared_test_key(nodeid: str, *own_inputs: tuple[str, str]) -> keys.UnitKey:
    """The per-test key of the test *nodeid* names from the repo root, from its file's inputs.

    keys.py::test_unit_key hashes no input naming the test, so with no *own_inputs* two tests
    of one file whose recordings read the same paths get equal keys, as in production.
    """
    test_file = nodeid.split('::', 1)[0]
    return keys.UnitKey.of(
        per_test_unit_id(nodeid), UnitTier.TEST, 's',
        (('spec', 's'), (f'tree:{test_file}', 'f' * 40), *own_inputs),
    )


def _test_key(nodeid: str) -> keys.UnitKey:
    """*nodeid*'s per-test key, with an input unique to it so its key, and so its eviction, is its own."""
    return _shared_test_key(nodeid, ('test', nodeid))


KA_T1 = _test_key('alpha/tests/test_a.py::t1')
KG_T1, KG_T2 = _test_key('gamma/tests/test_g.py::t1'), _test_key('gamma/tests/test_g.py::t2')
KSCRIPTS_T1 = _test_key('tests/scripts/test_s.py::t1')


class _Seeded:
    """A real registry with greens for alpha, beta and gamma; alpha's and beta's consumed by HEAD."""

    def __init__(self, db_path: Path, t0: datetime = T0) -> None:
        self.now = t0
        self.registry = registry.Registry(db_path, clock=lambda: self.now)
        self.entry_alpha = self.green(KA)
        self.entry_beta = self.green(KB)
        self.entry_gamma = self.green(KG)
        self.consume(HEAD, self.entry_alpha, self.entry_beta)

    def green(self, key: keys.UnitKey) -> registry.Entry:
        return asyncio.run(self.registry.record_green(key, evidence_event_id=7, run_id='r1', sha='abc'))

    def consume(self, head: str, *entries: registry.Entry) -> None:
        asyncio.run(self.registry.consume(head, entries))

    def advance(self, delta: timedelta) -> datetime:
        self.now += delta
        return self.now

    def leak(self, head: str, *nodes: str) -> audit.LeakResponse:
        verdict = asyncio.run(audit.attribute(head, nodes, self.registry))
        return asyncio.run(audit.apply(verdict, self.registry, self.now))

    def policy(self) -> registry.PolicyState:
        return asyncio.run(self.registry.policy_state())

    def present(self, key: keys.UnitKey) -> bool:
        return bool(asyncio.run(self.registry.view([key])).entries)

    def fresh_leak_source(self, key: keys.UnitKey, head: str) -> None:
        """A NEW consumed entry for *key*'s unit: entry ids are never reused, so its leak is a new identity."""
        self.consume(head, self.green(key))


@pytest.fixture
def seeded(tmp_path: Path) -> _Seeded:
    return _Seeded(tmp_path / 'verify_cache.db')


def _records(state: registry.PolicyState) -> list[audit.LeakRecord]:
    return [audit.LeakRecord.parse(text) for text in state.leaks]


class TestAttribute:
    def test_a_node_on_a_consumed_unit_is_attributed_to_its_entry(self, seeded):
        verdict = asyncio.run(audit.attribute(HEAD, (ALPHA_NODE, ALPHA_NODE_TWO), seeded.registry))

        assert len(verdict.attributions) == 1
        attribution = verdict.attributions[0]
        assert attribution.entry == seeded.entry_alpha
        assert attribution.nodes == (ALPHA_NODE, ALPHA_NODE_TWO)
        record = attribution.record(T0)
        assert (record.unit_id, record.key, record.entry_id, record.evidence_event_id, record.landing_sha) == (
            'module:alpha:test', KA.key, seeded.entry_alpha.entry_id, 7, HEAD,
        )
        assert record.nodes == (ALPHA_NODE, ALPHA_NODE_TWO)
        assert verdict.unattributed == ()

    def test_a_unit_that_ran_and_an_unqualified_node_are_unattributed(self, seeded):
        verdict = asyncio.run(audit.attribute(HEAD, (GAMMA_NODE, UNQUALIFIED_NODE), seeded.registry))

        assert verdict.attributions == ()
        assert verdict.unattributed == (GAMMA_NODE, UNQUALIFIED_NODE)
        assert seeded.present(KG)
        assert seeded.policy() == registry.PolicyState()

    def test_a_leg_node_is_attributed_to_its_legs_entry_not_the_modules_test_entry(self, seeded):
        entry_lint = seeded.green(KA_LINT)
        seeded.consume(HEAD, entry_lint)

        verdict = asyncio.run(audit.attribute(HEAD, (ALPHA_LINT_NODE,), seeded.registry))

        (attribution,) = verdict.attributions
        assert attribution.entry == entry_lint
        assert attribution.record(T0).unit_id == 'module:alpha:lint'
        assert verdict.unattributed == ()

    def test_a_leg_node_on_a_leg_that_ran_is_unattributed(self, seeded):
        seeded.consume(HEAD, seeded.green(KA_LINT))

        verdict = asyncio.run(audit.attribute(HEAD, (ALPHA_TYPE_NODE,), seeded.registry))

        assert verdict.attributions == ()
        assert verdict.unattributed == (ALPHA_TYPE_NODE,)

    @pytest.mark.defect('followup:9027:26dab1327e9e6ad5')
    def test_a_node_replayed_per_test_is_attributed_to_its_test_entry(self, seeded):
        entry = seeded.green(KG_T1)
        seeded.consume(HEAD, entry)

        verdict = asyncio.run(audit.attribute(HEAD, (GAMMA_NODE,), seeded.registry))

        (attribution,) = verdict.attributions
        assert attribution.entry == entry
        assert attribution.nodes == (GAMMA_NODE,)
        record = attribution.record(T0)
        assert (record.unit_id, record.key, record.entry_id, record.landing_sha) == (
            per_test_unit_id('gamma/tests/test_g.py::t1'), KG_T1.key, entry.entry_id, HEAD,
        )
        assert verdict.unattributed == ()

    def test_a_tree_rooted_modules_node_is_attributed_to_its_verbatim_test_entry(self, seeded):
        entry = seeded.green(KSCRIPTS_T1)
        seeded.consume(HEAD, entry)

        verdict = asyncio.run(audit.attribute(HEAD, (SCRIPTS_NODE,), seeded.registry))

        (attribution,) = verdict.attributions
        assert (attribution.entry, attribution.nodes) == (entry, (SCRIPTS_NODE,))
        assert verdict.unattributed == ()

    def test_a_node_is_charged_to_its_module_entry_and_its_test_entry_when_the_landing_consumed_both(self, seeded):
        entry_test = seeded.green(KA_T1)
        seeded.consume(HEAD, entry_test)

        verdict = asyncio.run(audit.attribute(HEAD, (ALPHA_NODE,), seeded.registry))

        assert [(attribution.entry, attribution.nodes) for attribution in verdict.attributions] == [
            (seeded.entry_alpha, (ALPHA_NODE,)), (entry_test, (ALPHA_NODE,)),
        ]
        assert verdict.unattributed == ()

    def test_another_tests_per_test_replay_does_not_attribute_a_node(self, seeded):
        seeded.consume(HEAD, seeded.green(KG_T2))

        verdict = asyncio.run(audit.attribute(HEAD, (GAMMA_NODE,), seeded.registry))

        assert verdict.attributions == ()
        assert verdict.unattributed == (GAMMA_NODE,)
        assert seeded.present(KG_T2)

    def test_nothing_reproduced_never_touches_the_registry(self, tmp_path):
        db_path = tmp_path / 'absent' / 'verify_cache.db'

        verdict = asyncio.run(audit.attribute(HEAD, (), registry.Registry(db_path)))

        assert (verdict.attributions, verdict.unattributed) == ((), ())
        assert not db_path.exists()


class TestApply:
    def test_row_12_one_leak_evicts_its_key_and_starts_the_streak(self, seeded):
        response = seeded.leak(HEAD, ALPHA_NODE)

        assert not seeded.present(KA)
        assert seeded.present(KB)
        assert response.evicted == {KA.key: 1}
        assert response.counted == ((KA.unit_id, KA.key, seeded.entry_alpha.entry_id),)
        assert response.policy.streak == 1
        assert response.policy.streak == len(response.streak_leaks)
        assert [leak.identity for leak in response.streak_leaks] == list(response.counted)
        assert not response.policy.is_disabled(seeded.now)
        assert (response.newly_disabled, response.l2_required) == (False, False)

    def test_a_leg_leak_evicts_only_its_legs_key(self, seeded):
        seeded.consume(HEAD, seeded.green(KA_LINT))

        response = seeded.leak(HEAD, ALPHA_LINT_NODE)

        assert not seeded.present(KA_LINT)
        assert seeded.present(KA)
        assert response.policy.streak == 1

    @pytest.mark.defect('followup:9027:26dab1327e9e6ad5')
    def test_a_per_test_leak_evicts_its_key_and_starts_the_streak(self, seeded):
        entry = seeded.green(KG_T1)
        seeded.consume(HEAD, entry)

        response = seeded.leak(HEAD, GAMMA_NODE)

        assert response.evicted == {KG_T1.key: 1}
        assert not seeded.present(KG_T1)
        assert seeded.present(KG)
        assert response.counted == ((KG_T1.unit_id, KG_T1.key, entry.entry_id),)
        assert response.policy.streak == 1
        assert not response.policy.is_disabled(seeded.now)
        assert response.newly_disabled is False

    def test_a_per_test_leak_evicts_every_green_sharing_its_key_and_counts_only_its_own(self, seeded):
        t1, t2 = _shared_test_key('gamma/tests/test_g.py::t1'), _shared_test_key('gamma/tests/test_g.py::t2')
        assert t1.key == t2.key
        entry_t1, _ = seeded.green(t1), seeded.green(t2)
        seeded.consume(HEAD, entry_t1)

        response = seeded.leak(HEAD, GAMMA_NODE)

        assert response.evicted == {t1.key: 2}
        assert not seeded.present(t1)
        assert not seeded.present(t2)
        assert response.counted == ((t1.unit_id, t1.key, entry_t1.entry_id),)
        assert response.policy.streak == 1

    def test_two_per_test_leaks_in_one_verdict_disable_at_once(self, seeded):
        seeded.consume(HEAD, seeded.green(KG_T1), seeded.green(KG_T2))

        response = seeded.leak(HEAD, GAMMA_NODE, GAMMA_NODE_TWO)

        assert response.policy.streak == 2
        assert response.policy.is_disabled(seeded.now)
        assert response.newly_disabled

    def test_the_same_leak_delivered_again_counts_once(self, seeded):
        for _ in range(3):
            response = seeded.leak(HEAD, ALPHA_NODE)

        assert response.policy.streak == 1
        assert response.counted == ()
        assert len(seeded.policy().leaks) == 1

    def test_row_13_a_second_leak_inside_seven_days_disables_for_fourteen(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE)
        now = seeded.advance(timedelta(days=2))

        response = seeded.leak(HEAD, BETA_NODE)

        state = seeded.policy()
        assert state.disabled_until == now + timedelta(days=14)
        assert state.reason and 'module:alpha:test' in state.reason and 'module:beta:test' in state.reason
        assert {record.unit_id for record in _records(state)} == {'module:alpha:test', 'module:beta:test'}
        assert (response.newly_disabled, response.l2_required) == (True, True)
        assert response.policy.streak == len(response.streak_leaks) == 2
        view = asyncio.run(seeded.registry.view([KG]))
        for role in ('task', 'merge'):
            decision = policy.decide(_BOTH_ON, role, KG, view, never_cache=False, now=now)
            assert decision.decision is policy.Decision.DISABLED

    def test_a_leak_eight_days_after_the_first_starts_a_new_streak(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE)
        seeded.advance(timedelta(days=8))

        response = seeded.leak(HEAD, BETA_NODE)

        assert response.policy.streak == 1
        assert response.policy.disabled_until is None
        assert [record.unit_id for record in _records(seeded.policy())] == ['module:alpha:test', 'module:beta:test']

    def test_a_leak_redelivered_after_the_window_never_counts_again(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE)
        seeded.advance(timedelta(days=8))

        redelivered = seeded.leak(HEAD, ALPHA_NODE)

        assert redelivered.counted == ()
        assert redelivered.policy.streak == 0
        [alpha] = _records(seeded.policy())
        assert (alpha.unit_id, alpha.detected_at) == ('module:alpha:test', T0)

        beta = seeded.leak(HEAD, BETA_NODE)

        assert beta.policy.streak == 1
        assert not beta.policy.is_disabled(seeded.now)
        assert beta.newly_disabled is False

    def test_an_aged_record_is_kept_while_its_landing_still_replays_it_and_dropped_once_pruned(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE)
        seeded.advance(timedelta(days=8))
        asyncio.run(seeded.registry.prune(entries_recorded_before=T0 - timedelta(days=1), consumed_before=seeded.now))
        seeded.fresh_leak_source(KB, LATER_HEAD)

        seeded.leak(LATER_HEAD, BETA_NODE)

        assert [record.unit_id for record in _records(seeded.policy())] == ['module:beta:test']

    def test_two_distinct_leaks_in_one_verdict_disable_at_once(self, seeded):
        response = seeded.leak(HEAD, ALPHA_NODE, BETA_NODE)

        assert response.policy.streak == 2
        assert response.policy.is_disabled(seeded.now)
        assert response.newly_disabled

    def test_while_disabled_a_new_leak_is_recorded_and_the_disable_holds_until_it_expires(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE, BETA_NODE)
        until = seeded.policy().disabled_until
        assert until is not None
        seeded.advance(timedelta(days=3))
        seeded.fresh_leak_source(KA, LATER_HEAD)

        during = seeded.leak(LATER_HEAD, ALPHA_NODE)

        assert during.policy.disabled_until == until
        assert len(during.policy.leaks) == 3
        assert (during.newly_disabled, during.l2_required) == (False, True)

        seeded.now = until + timedelta(days=1)
        seeded.fresh_leak_source(KB, 'c3' * 20)
        after = seeded.leak('c3' * 20, BETA_NODE)

        state = seeded.policy()
        assert state.disabled_until is None
        assert state.reason == f'kill switch expired at {until.isoformat()}'
        assert state.streak == 1
        assert (after.newly_disabled, after.l2_required) == (False, False)

    def test_an_empty_verdict_reports_the_live_disable_and_writes_nothing(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE, BETA_NODE)
        before = seeded.policy()
        assert before.disabled_until is not None

        response = asyncio.run(audit.apply(audit.AuditVerdict((), ()), seeded.registry, seeded.now))

        assert response.l2_required is True
        assert response.newly_disabled is False
        assert response.leaks == ()
        assert response.policy == before
        assert seeded.policy() == before
        assert {leak.unit_id for leak in response.streak_leaks} == {'module:alpha:test', 'module:beta:test'}

        seeded.now = before.disabled_until + timedelta(days=1)
        expired = asyncio.run(audit.apply(audit.AuditVerdict((), ()), seeded.registry, seeded.now))

        assert expired.l2_required is False

    def test_a_live_disables_streak_is_read_at_its_trip_past_the_leak_window(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE, BETA_NODE)
        tripped = seeded.policy()
        seeded.advance(timedelta(days=9))
        assert tripped.is_disabled(seeded.now)

        empty = asyncio.run(audit.apply(audit.AuditVerdict((), ()), seeded.registry, seeded.now))
        redelivered = seeded.leak(HEAD, ALPHA_NODE)

        for response in (empty, redelivered):
            assert {leak.unit_id for leak in response.streak_leaks} == {'module:alpha:test', 'module:beta:test'}
        assert seeded.policy() == tripped


class TestEnable:
    def test_enable_clears_the_disable_and_the_old_leaks_never_count_again(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE, BETA_NODE)
        now = seeded.advance(timedelta(hours=1))

        state = asyncio.run(audit.enable(seeded.registry, 'fixed the key', now))

        assert state == seeded.policy()
        assert state.disabled_until is None
        assert state.reason and 'fixed the key' in state.reason
        assert state.streak == 0
        assert seeded.leak(HEAD, ALPHA_NODE).policy.streak == 0
        seeded.fresh_leak_source(KA, LATER_HEAD)
        assert seeded.leak(LATER_HEAD, ALPHA_NODE).policy.streak == 1

    def test_enable_holds_past_the_leak_window(self, seeded):
        seeded.leak(HEAD, ALPHA_NODE, BETA_NODE)
        now = seeded.advance(timedelta(days=8))
        assert seeded.policy().is_disabled(now)
        asyncio.run(audit.enable(seeded.registry, 'fixed the key', now))

        response = seeded.leak(HEAD, ALPHA_NODE, BETA_NODE)

        assert response.policy.streak == 0
        assert not response.policy.is_disabled(seeded.now)
        assert response.l2_required is False
        assert response.counted == ()

    @pytest.mark.parametrize('reason', ['', '   '])
    def test_a_blank_reason_is_refused(self, seeded, reason):
        with pytest.raises(ValueError, match='reason'):
            asyncio.run(audit.enable(seeded.registry, reason, seeded.now))


def _config(project: Path) -> Path:
    cfg = project / 'dark-factory-orchestrator.yaml'
    cfg.write_text(yaml.dump({'project_root': str(project)}))
    return cfg


class TestLeakRecordParse:
    @pytest.mark.parametrize('text', [
        'not json',
        '[]',
        '{"unit_id": "module:alpha:test"}',
    ])
    def test_a_malformed_record_is_rejected_naming_it(self, text):
        with pytest.raises(ValueError, match='malformed verify-cache leak record') as raised:
            audit.LeakRecord.parse(text)
        assert repr(text) in str(raised.value)


class TestEnableCli:
    def test_enable_clears_a_disabled_registry_and_status_shows_it(self, tmp_path):
        seeded = _Seeded(registry.registry_db_path(tmp_path), t0=datetime.now(UTC))
        seeded.leak(HEAD, ALPHA_NODE, BETA_NODE)
        assert seeded.policy().is_disabled(datetime.now(UTC))
        cfg = _config(tmp_path)

        result = CliRunner().invoke(main, ['verify-cache', 'enable', '--reason', 'fixed X', '--config', str(cfg)])

        assert result.exit_code == 0, result.output
        assert 'policy: enabled (streak 0)' in result.output, result.output
        status = CliRunner().invoke(main, ['verify-cache', 'status', '--config', str(cfg)])
        assert 'policy: enabled' in status.output, status.output
        assert 'fixed X' in (seeded.policy().reason or '')

    def test_enable_resolves_the_pending_kill_switch_blocker(self, tmp_path):
        seeded = _Seeded(registry.registry_db_path(tmp_path), t0=datetime.now(UTC))
        queue_dir = escalation_queue_dir(tmp_path)
        hook = audit_hook.VerifyCacheAuditHook(seeded.registry, EscalationQueue(queue_dir), now=lambda: seeded.now)
        asyncio.run(hook(AUDIT_COMMAND, HEAD, _reproduced(ALPHA_NODE, BETA_NODE), ()))
        [blocker] = EscalationQueue(queue_dir).get_by_task(audit_hook.AUDIT_ESCALATION_SENTINEL, status='pending')

        result = CliRunner().invoke(
            main, ['verify-cache', 'enable', '--reason', 'fixed X', '--config', str(_config(tmp_path))],
        )

        assert result.exit_code == 0, result.output
        assert f'resolved kill-switch blocker {blocker.id}' in result.output, result.output
        resolved = EscalationQueue(queue_dir).get(blocker.id)
        assert resolved is not None
        assert (resolved.status, resolved.resolved_by) == ('resolved', 'interactive')
        assert 'fixed X' in (resolved.resolution or '')

    def test_a_missing_reason_is_a_usage_error(self, tmp_path):
        result = CliRunner().invoke(main, ['verify-cache', 'enable', '--config', str(_config(tmp_path))])

        assert result.exit_code == 2, result.output
        assert '--reason' in result.output, result.output


def _reproduced(*nodes: str) -> Confirmed:
    return Confirmed(ConfirmMode.INTERSECTED, nodes, (), ())


def _expired_resolution(until: datetime) -> str:
    """The one resolution text an expired disable's blocker gets, whichever audit red resolves it."""
    return (
        'The kill-switch disable this blocker describes has ended: '
        f'the cache is enabled (kill switch expired at {until.isoformat()}).'
    )


class _RefusingQueue(EscalationQueue):
    """A real escalation queue whose submit fails like a read-only store while *refusing* is set."""

    refusing: bool = True

    def submit(self, escalation: Escalation) -> str:
        if self.refusing:
            raise OSError('escalation queue is read-only')
        return super().submit(escalation)


class _Hooked:
    """The step-7 fixture registry behind a real VerifyCacheAuditHook and a real escalation queue."""

    def __init__(self, tmp_path: Path, *, queue: EscalationQueue | None = None) -> None:
        self.seeded = _Seeded(tmp_path / 'verify_cache.db')
        self.queue = queue if queue is not None else EscalationQueue(tmp_path / 'escalations')
        self.hook = audit_hook.VerifyCacheAuditHook(self.seeded.registry, self.queue, now=lambda: self.seeded.now)

    def call(self, outcome, *, command: str = AUDIT_COMMAND, head: str = HEAD):
        return asyncio.run(self.hook(command, head, outcome, ()))

    def pending(self):
        return self.queue.get_by_task(audit_hook.AUDIT_ESCALATION_SENTINEL, status='pending')


@pytest.fixture
def hooked(tmp_path: Path) -> _Hooked:
    return _Hooked(tmp_path)


class TestAuditHook:
    def test_row_12_a_leak_is_evicted_and_reported_as_a_note(self, hooked):
        notes = hooked.call(_reproduced(ALPHA_NODE))

        assert len(notes) == 1
        note = notes[0]
        assert (note.source, note.node) == ('verify-cache-audit', ALPHA_NODE)
        entry = hooked.seeded.entry_alpha
        for named in ('module:alpha:test', KA.key, f'entry {entry.entry_id}', HEAD, 'evidence event 7'):
            assert named in note.text, note.text
        assert not hooked.seeded.present(KA)
        assert hooked.seeded.policy().streak == 1
        assert hooked.pending() == []

    def test_a_leg_leak_is_noted_on_its_leg_node(self, hooked):
        hooked.seeded.consume(HEAD, hooked.seeded.green(KA_LINT))

        (note,) = hooked.call(_reproduced(ALPHA_LINT_NODE))

        assert note.node == ALPHA_LINT_NODE
        for named in ('module:alpha:lint', KA_LINT.key):
            assert named in note.text, note.text

    @pytest.mark.defect('followup:9027:26dab1327e9e6ad5')
    def test_a_per_test_leak_is_evicted_and_noted_on_its_node(self, hooked):
        entry = hooked.seeded.green(KG_T1)
        hooked.seeded.consume(HEAD, entry)

        (note,) = hooked.call(_reproduced(GAMMA_NODE))

        assert (note.source, note.node) == ('verify-cache-audit', GAMMA_NODE)
        for named in (per_test_unit_id('gamma/tests/test_g.py::t1'), KG_T1.key, f'entry {entry.entry_id}', HEAD):
            assert named in note.text, note.text
        assert not hooked.seeded.present(KG_T1)
        assert hooked.seeded.policy().streak == 1

    def test_the_same_leak_on_three_passes_is_reported_each_time_and_counted_once(self, hooked):
        for _ in range(3):
            assert len(hooked.call(_reproduced(ALPHA_NODE))) == 1
            hooked.seeded.advance(timedelta(minutes=30))

        assert hooked.seeded.policy().streak == 1

    def test_row_13_a_second_leak_disables_and_files_one_l2_blocker(self, hooked):
        hooked.call(_reproduced(ALPHA_NODE))
        hooked.seeded.advance(timedelta(days=1))
        hooked.seeded.fresh_leak_source(KB, LATER_HEAD)

        hooked.call(_reproduced(BETA_NODE), head=LATER_HEAD)

        summary = asyncio.run(hooked.seeded.registry.summary())
        assert 'DISABLED' in render_status(_BOTH_ON, summary, hooked.seeded.now)[-1]
        [blocker] = hooked.pending()
        assert (blocker.level, blocker.severity, blocker.category) == (2, 'critical', EscalationCategory.RISK_IDENTIFIED)
        assert blocker.agent_role == audit_hook.AUDIT_ESCALATION_ROLE
        assert blocker.agent_role.startswith('orchestrator-')
        assert blocker.agent_role != 'orchestrator-offline-lane'
        assert blocker.task_id == audit_hook.AUDIT_ESCALATION_SENTINEL
        assert len(blocker.summary) <= 200
        told = f'{blocker.summary}\n{blocker.detail}\n{blocker.suggested_action}'
        for named in ('module:alpha:test', 'module:beta:test', HEAD, LATER_HEAD, KA.key, KB.key):
            assert named in told, told
        assert 'orchestrator verify-cache enable' in told, told

    def test_the_blocker_names_only_the_leaks_the_streak_counts(self, hooked):
        earlier_head = 'c0' * 20
        hooked.seeded.consume(earlier_head, hooked.seeded.entry_gamma)
        hooked.call(_reproduced(GAMMA_NODE), head=earlier_head)
        hooked.seeded.advance(timedelta(days=8))

        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))

        [blocker] = hooked.pending()
        assert 'module:alpha:test' in blocker.summary and 'module:beta:test' in blocker.summary, blocker.summary
        assert 'module:gamma:test' not in blocker.summary, blocker.summary
        [gamma_line] = [line for line in blocker.detail.splitlines() if 'module:gamma:test' in line]
        assert gamma_line.endswith(' (not counting toward the streak)'), gamma_line
        counting = [line for line in blocker.detail.splitlines() if 'module:alpha:test' in line or 'module:beta:test' in line]
        assert counting and not [line for line in counting if 'not counting' in line], blocker.detail

    def test_a_disabled_cache_files_no_second_blocker_until_the_first_is_resolved(self, hooked):
        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))
        [blocker] = hooked.pending()
        hooked.seeded.fresh_leak_source(KA, LATER_HEAD)

        hooked.call(_reproduced(ALPHA_NODE), head=LATER_HEAD)

        assert [esc.id for esc in hooked.pending()] == [blocker.id]
        assert hooked.queue is not None
        hooked.queue.resolve(blocker.id, 'root cause fixed', resolution_class='actionable')
        asyncio.run(audit.enable(hooked.seeded.registry, 'root cause fixed', hooked.seeded.now))
        hooked.seeded.fresh_leak_source(KA, 'c3' * 20)
        hooked.seeded.fresh_leak_source(KB, 'c3' * 20)
        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE), head='c3' * 20)
        assert [esc.id for esc in hooked.pending()] != [blocker.id]
        assert len(hooked.pending()) == 1

    def test_a_re_trip_after_an_enable_only_re_enable_files_a_new_blocker(self, hooked):
        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))
        [first] = hooked.pending()
        asyncio.run(audit.enable(hooked.seeded.registry, 'root cause fixed', hooked.seeded.now))
        hooked.seeded.advance(timedelta(days=3))
        retrip_head = 'c4' * 20
        hooked.seeded.fresh_leak_source(KA, retrip_head)
        hooked.seeded.fresh_leak_source(KB, retrip_head)

        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE), head=retrip_head)

        until = hooked.seeded.policy().disabled_until
        assert until is not None
        [second] = hooked.pending()
        assert second.id != first.id
        assert until.isoformat() in second.summary, second.summary
        assert retrip_head in second.detail, second.detail
        superseded = hooked.queue.get(first.id)
        assert superseded is not None
        assert (superseded.status, superseded.resolved_by) == ('resolved', audit_hook.AUDIT_ESCALATION_ROLE)

    def test_an_expired_disables_blocker_is_resolved_by_the_next_attributable_pass(self, hooked):
        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))
        [blocker] = hooked.pending()
        until = hooked.seeded.policy().disabled_until
        assert until is not None
        hooked.seeded.now = until + timedelta(days=1)
        hooked.seeded.fresh_leak_source(KA, LATER_HEAD)

        hooked.call(_reproduced(ALPHA_NODE), head=LATER_HEAD)

        assert hooked.pending() == []
        resolved = hooked.queue.get(blocker.id)
        assert resolved is not None and resolved.status == 'resolved'
        assert resolved.resolution == _expired_resolution(until)

    def test_a_failed_trip_filing_is_retried_by_the_next_reproduced_red_though_it_attributes_nothing(self, tmp_path):
        queue = _RefusingQueue(tmp_path / 'escalations')
        hooked = _Hooked(tmp_path, queue=queue)
        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))
        until = hooked.seeded.policy().disabled_until
        assert until is not None
        assert hooked.seeded.policy().is_disabled(hooked.seeded.now)
        assert hooked.pending() == []

        queue.refusing = False
        hooked.seeded.advance(timedelta(hours=1))

        assert hooked.call(_reproduced(GAMMA_NODE), head=LATER_HEAD) == ()

        [blocker] = hooked.pending()
        assert (blocker.level, blocker.severity) == (2, 'critical')
        assert blocker.task_id == audit_hook.AUDIT_ESCALATION_SENTINEL
        assert until.isoformat() in blocker.summary, blocker.summary
        for unit in ('module:alpha:test', 'module:beta:test'):
            assert unit in blocker.detail, blocker.detail

        hooked.call(_reproduced(GAMMA_NODE), head=LATER_HEAD)

        assert [esc.id for esc in hooked.pending()] == [blocker.id]

    def test_a_trip_filing_retried_past_the_leak_window_names_the_leaks_that_tripped_it(self, tmp_path):
        queue = _RefusingQueue(tmp_path / 'escalations')
        hooked = _Hooked(tmp_path, queue=queue)
        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))
        assert hooked.pending() == []
        queue.refusing = False
        hooked.seeded.advance(timedelta(days=9))
        assert hooked.seeded.policy().is_disabled(hooked.seeded.now)

        hooked.call(_reproduced(GAMMA_NODE), head=LATER_HEAD)

        [blocker] = hooked.pending()
        assert 'module:alpha:test' in blocker.summary and 'module:beta:test' in blocker.summary, blocker.summary
        assert 'not counting toward the streak' not in blocker.detail, blocker.detail

    def test_a_hand_resolved_blocker_is_re_filed_while_the_cache_stays_disabled(self, hooked):
        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))
        [resolved_by_hand] = hooked.pending()
        hooked.queue.resolve(resolved_by_hand.id, 'resolved by hand, without verify-cache enable', resolution_class='actionable')

        hooked.call(_reproduced(GAMMA_NODE), head=LATER_HEAD)

        assert hooked.seeded.policy().is_disabled(hooked.seeded.now)
        [refiled] = hooked.pending()
        assert refiled.id != resolved_by_hand.id
        assert refiled.root_cause == resolved_by_hand.root_cause

    def test_an_expired_disables_blocker_is_resolved_by_an_unattributable_red(self, hooked):
        hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))
        [blocker] = hooked.pending()
        until = hooked.seeded.policy().disabled_until
        assert until is not None
        hooked.seeded.now = until + timedelta(days=1)

        assert hooked.call(_reproduced(GAMMA_NODE), head=LATER_HEAD) == ()

        assert hooked.pending() == []
        resolved = hooked.queue.get(blocker.id)
        assert resolved is not None and resolved.status == 'resolved'
        assert resolved.resolution == _expired_resolution(until)

    def test_row_14_a_red_on_a_unit_that_ran_takes_the_ordinary_path(self, hooked):
        assert hooked.call(_reproduced(GAMMA_NODE)) == ()
        assert hooked.seeded.present(KG)
        assert hooked.seeded.policy().streak == 0

    def test_an_unconfirmable_outcome_touches_nothing(self, tmp_path):
        db_path = tmp_path / 'absent' / 'verify_cache.db'
        hook = audit_hook.VerifyCacheAuditHook(registry.Registry(db_path), EscalationQueue(tmp_path / 'escalations'))
        outcome = Unconfirmable(UnconfirmableReason.CONFIRM_EXITED_NONZERO_NAMING_NO_TEST, '1')

        assert asyncio.run(hook(AUDIT_COMMAND, HEAD, outcome, ())) == ()
        assert not db_path.exists()

    @pytest.mark.parametrize('outcome', [
        Confirmed(ConfirmMode.INTERSECTED, (), (ALPHA_NODE,), ()),
        Confirmed(ConfirmMode.INTERSECTED, (), (), (ALPHA_NODE,)),
    ])
    def test_a_cleared_or_inconclusive_node_is_never_attributed(self, hooked, outcome):
        assert hooked.call(outcome) == ()
        assert hooked.seeded.present(KA)

    def test_another_lane_command_is_not_the_audit(self, hooked):
        assert hooked.call(_reproduced(ALPHA_NODE), command='qdrant-integration') == ()
        assert hooked.seeded.present(KA)

    def test_an_unusable_registry_raises_for_the_lane_to_log(self, tmp_path):
        directory = tmp_path / 'a-directory'
        directory.mkdir()
        corrupt = tmp_path / 'corrupt.db'
        corrupt.write_bytes(b'this is not a sqlite database' * 64)
        for db_path in (directory, corrupt):
            hook = audit_hook.VerifyCacheAuditHook(registry.Registry(db_path), EscalationQueue(tmp_path / 'escalations'))
            with pytest.raises(registry.RegistryError):
                asyncio.run(hook(AUDIT_COMMAND, HEAD, _reproduced(ALPHA_NODE), ()))

    def test_a_failed_policy_write_leaves_the_eviction_done(self, tmp_path):
        seeded = _Seeded(tmp_path / 'verify_cache.db')

        class _WriteFails(registry.Registry):
            async def write_policy_state(self, state: registry.PolicyState) -> None:
                raise registry.RegistryError(tmp_path / 'verify_cache.db', 'disk full')

        hook = audit_hook.VerifyCacheAuditHook(_WriteFails(tmp_path / 'verify_cache.db'), EscalationQueue(tmp_path / 'escalations'))

        with pytest.raises(registry.RegistryError):
            asyncio.run(hook(AUDIT_COMMAND, HEAD, _reproduced(ALPHA_NODE), ()))
        assert not seeded.present(KA)

    def test_a_failing_queue_costs_the_blocker_never_the_notes(self, tmp_path, caplog):
        hooked = _Hooked(tmp_path, queue=_RefusingQueue(tmp_path / 'escalations'))

        with caplog.at_level(logging.ERROR, logger=audit_hook.__name__):
            notes = hooked.call(_reproduced(ALPHA_NODE, BETA_NODE))

        assert len(notes) == 2
        assert hooked.seeded.policy().is_disabled(hooked.seeded.now)
        assert hooked.pending() == []
        [logged] = [record for record in caplog.records if 'kill-switch blocker' in record.getMessage()]
        assert logged.exc_info is not None

    def test_an_unattributable_red_with_no_consumption_on_record_is_logged_once(self, tmp_path, caplog):
        unconsumed = registry.Registry(tmp_path / 'verify_cache.db')
        asyncio.run(unconsumed.record_green(KA, evidence_event_id=7, run_id='r1', sha='abc'))
        hook = audit_hook.VerifyCacheAuditHook(unconsumed, EscalationQueue(tmp_path / 'escalations'))

        with caplog.at_level(logging.WARNING, logger=audit_hook.__name__):
            for _ in range(2):
                assert asyncio.run(hook(AUDIT_COMMAND, HEAD, _reproduced(ALPHA_NODE), ())) == ()

        assert len([record for record in caplog.records if 'records no consumption' in record.getMessage()]) == 1

    def test_an_unattributable_red_beside_recorded_consumptions_logs_nothing(self, hooked, caplog):
        with caplog.at_level(logging.WARNING, logger=audit_hook.__name__):
            assert hooked.call(_reproduced(GAMMA_NODE)) == ()

        assert not [record for record in caplog.records if 'records no consumption' in record.getMessage()]

    def test_a_note_states_the_kill_switch_when_the_cache_is_disabled(self, hooked):
        [quiet] = hooked.call(_reproduced(ALPHA_NODE))
        assert 'DISABLED' not in quiet.text

        hooked.seeded.fresh_leak_source(KB, LATER_HEAD)
        [tripped] = hooked.call(_reproduced(BETA_NODE), head=LATER_HEAD)

        until = hooked.seeded.policy().disabled_until
        assert until is not None
        assert f'verify cache DISABLED until {until.isoformat()}' in tripped.text, tripped.text
