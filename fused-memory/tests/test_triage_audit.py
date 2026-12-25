"""The blind preview audit: who is audited, what the sweep said, and what ζ is handed (PRD write-triage-shadow §4, leaf ε).

Membership half: ``maintenance/triage_audit.py`` over a real TriageStore
holding settled trials with ShadowVerdicts and frozen pairs, a real
``link_heal.db`` written through LinkHealLedger's writer API and a real audit
ledger. No model is called here.
"""

from __future__ import annotations

import asyncio
import hashlib
import itertools
import json
import re
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _triage_audit_fixtures import (
    CHILD_TEXT,
    LOSS_SPAN,
    PARENT_TEXT,
    PROJECT,
    SWEEP_MODEL,
    SWEEP_PROMPT_SHA256,
    T0,
    LinkHealBuilder,
    ReplayReaderCall,
    SettableClock,
    SweptLink,
    TrialBuilder,
    sha,
    shadow_store,
    shadow_verdict,
    tagged,
)
from _triage_observer_fixtures import POLICY, REPLAY_WINDOW, store_at
from df_pytest_child_env import workspace_child_env

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.link_heal_ledger import LEDGER_FILENAME
from fused_memory.maintenance.triage_audit import (
    CONTROL_SAMPLER_VERSION,
    AuditDeps,
    AuditExpectations,
    AuditRefusal,
    ControlSampler,
    MemberRole,
    OpFlag,
    RunReport,
    audit_snapshot,
    collect_membership,
    render_separations,
    run_audit,
    survey_epoch,
)
from fused_memory.maintenance.triage_audit_ledger import (
    AuditKey,
    AuditLedger,
    RouteState,
    RunOutcome,
    ledger_path,
)
from fused_memory.maintenance.triage_audit_render import RendererCommand
from fused_memory.maintenance.triage_readers import (
    QUESTIONS_DIGEST,
    Binary,
    HarmReading,
    MembershipReading,
    Question,
    QuoteField,
    QuoteRef,
    ReaderFault,
    ReaderId,
    ReaderOutcome,
    ReaderRoute,
    normalized,
)
from fused_memory.maintenance.triage_sweep_evidence import (
    AdjudicatorFingerprint,
    BaselineLink,
    SweepRating,
)
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    EvaluatedCursor,
    EvaluatedTrial,
    TrialKey,
)
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import TriageStore

# Medium: real sqlite stores on disk, and one test runs the δ2 renderer subprocess.
pytestmark = pytest.mark.medium

SEED = 1580701
SAMPLER = ControlSampler(seed=SEED)
FINGERPRINT = AdjudicatorFingerprint(model=SWEEP_MODEL, prompt_sha256=SWEEP_PROMPT_SHA256)
NOW = T0 + timedelta(days=1)

KEEP = ObservedAction.KEEP
STANDALONE = ObservedAction.STANDALONE
PREVIEW = ObservedAction.STANDALONE_WITH_PREVIEW


def expectations(**overrides) -> AuditExpectations:
    values = {
        'policy_digest': POLICY,
        'adjudicator': FINGERPRINT,
        'renderer_version': 1,
        'questions_digest': QUESTIONS_DIGEST,
        'sampler': SAMPLER,
    }
    values.update(overrides)
    return AuditExpectations(**values)


def rank(epoch_id: str, write_key: str, lifetime: int) -> str:
    """The sampler's rank, recomputed here from its stated definition."""
    joined = '\x00'.join((str(SEED), epoch_id, write_key, str(lifetime)))
    return hashlib.sha256(joined.encode()).hexdigest()


def swept(write_key: str, *, verdict: Verdict | None = Verdict.UNRELATED, **kwargs) -> SweptLink:
    """The sweep's examination of the link the trial *write_key* made, at its frozen texts."""
    return SweptLink(
        child_id=f'mem-{write_key}', parent_id=kwargs.pop('parent_id', 'mem-parent-1'),
        child_text=tagged(CHILD_TEXT, write_key), parent_text=PARENT_TEXT, verdict=verdict, **kwargs,
    )


@pytest_asyncio.fixture
async def world(tmp_path: Path):
    store, epoch = await shadow_store(tmp_path / 'store')
    ledger = AuditLedger(ledger_path(tmp_path), config=TriageAuditConfig())
    try:
        yield store, epoch, TrialBuilder(store, epoch), LinkHealBuilder(tmp_path / LEDGER_FILENAME), ledger
    finally:
        ledger.close()
        await store.close()


#: A fast stand-in for the δ2 command: the same reply shape, witness and preview label, every content shown.
FAKE_RENDERER_SOURCE = r"""
import json, sys
document = json.load(sys.stdin)
shown = []
for section in document['sections']:
    for entry in json.loads(section['reply'])['results']:
        shown.append(entry.get('content') or '')
        shown.extend(
            '- [Related note (separate record) · %s · %s] %s' % (
                note.get('id'), note.get('created_at') or 'undated', note.get('content') or '',
            )
            for note in entry.get('related_notes') or ()
        )
print(json.dumps({'renderer': {'related_notes': 1}, 'context': '\n'.join(shown)}))
"""
FAKE_RENDERER = RendererCommand(argv=(sys.executable, '-c', FAKE_RENDERER_SOURCE), timeout=30.0)


class NoSiblings:
    """A SiblingSource for earlier records with no existing children."""

    async def grouped_block(self, project_id: str, earlier_id: str):
        return None


async def snapshot_of(world, *, expected: AuditExpectations | None = None,
                      renderer: RendererCommand = FAKE_RENDERER, link_heal_path: Path | None = None,
                      audit: AuditLedger | None = None):
    store, epoch, _, ledger, own_audit = world
    membership = await collect_membership(store, epoch, sampler=SAMPLER)
    renders = await render_separations(membership, siblings=NoSiblings(), renderer=renderer)
    return await audit_snapshot(
        link_heal_path or ledger.path, audit or own_audit, epoch=epoch, membership=membership,
        expected=expected or expectations(), now=NOW, renders=renders,
    )


def keys(trials) -> list[str]:
    return [trial.evidence.record.key.write_key for trial in trials]


class TestMembership:
    @pytest.mark.asyncio
    async def test_changed_baseline_retained_and_gaps_are_all_accounted(self, world):
        store, epoch, trials, _, _ = world
        await trials.trial('w-sep', minute=1, action=STANDALONE)
        await trials.trial('w-prev', minute=2, action=PREVIEW)
        await trials.trial('w-keep', minute=3, action=KEEP)
        await trials.trial('w-pending', minute=4, action=None)
        # The baseline itself filed this standalone: nothing was separated, nothing retained.
        await trials.trial('w-unlinked', minute=5, action=STANDALONE, linked=False)

        membership = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(membership.changed) == ['w-sep', 'w-prev']
        assert keys(membership.retained) == ['w-keep']
        assert sorted(link.child_id for link in membership.baseline_links) == [
            'mem-w-keep', 'mem-w-pending', 'mem-w-prev', 'mem-w-sep',
        ]
        link = next(link for link in membership.baseline_links if link.child_id == 'mem-w-sep')
        assert link.project_id == PROJECT and link.parent_id == 'mem-parent-1'
        assert link.parent_sha256 == hashlib.sha256(PARENT_TEXT.encode()).hexdigest()
        assert membership.unevaluated == 1
        assert membership.verdict_lost == 0
        # One pending verdict could be a separation: never complete while it is pending.
        assert membership.complete is False

    @pytest.mark.asyncio
    async def test_a_member_whose_pair_is_gone_keeps_membership_incomplete(self, world):
        store, epoch, trials, _, _ = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE, stored_id='mem-w-sep')
        await store.erase_memory('mem-w-sep', at=T0 + timedelta(minutes=3))

        membership = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(membership.changed) == ['w-sep'], 'a member is never dropped silently'
        assert membership.evidence_lost == 1
        assert membership.members_without_pair == 1
        assert membership.complete is False

    @pytest.mark.asyncio
    async def test_complete_with_every_member_evaluated_and_controlled(self, world):
        store, epoch, trials, _, _ = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE)

        membership = await collect_membership(store, epoch, sampler=SAMPLER)

        assert membership.complete is True
        assert keys(membership.controls) == ['w-keep']

    @pytest.mark.asyncio
    async def test_a_treated_separation_is_a_changed_member_but_never_a_baseline_link(self, world):
        store, epoch, trials, _, _ = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-keep-2', minute=1.5, action=KEEP)
        await trials.trial('w-treated', minute=2, action=STANDALONE, treated=True)
        await trials.trial('w-treated-prev', minute=3, action=PREVIEW, treated=True)
        # A baseline standalone carries no verdict, so it is no treated separation.
        await trials.trial('w-unlinked', minute=4, action=STANDALONE, linked=False)

        membership = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(membership.changed) == ['w-treated', 'w-treated-prev']
        assert {link.child_id for link in membership.baseline_links} == {'mem-w-keep', 'mem-w-keep-2'}
        assert membership.withheld_links == tuple(
            BaselineLink(PROJECT, f'mem-{key}', 'mem-parent-1', sha(tagged(CHILD_TEXT, key)), sha(PARENT_TEXT))
            for key in ('w-treated', 'w-treated-prev')
        )
        assert (len(membership.controls), membership.controls_short, membership.complete) == (2, 0, True)
        record = membership.as_record()
        assert (record['withheld_links'], record['baseline_links']) == (2, 2)
        asked = {(item.key.write_key, item.question): item.role for item in membership.items()}
        assert {(q, role) for (key, q), role in asked.items() if key == 'w-treated-prev'} == {
            (Question.MEMBERSHIP, MemberRole.CHANGED), (Question.HARM, MemberRole.CHANGED),
            (Question.RENDERED, MemberRole.CHANGED),
        }
        assert {(q, role) for (key, q), role in asked.items() if key == 'w-treated'} == {
            (Question.MEMBERSHIP, MemberRole.CHANGED), (Question.HARM, MemberRole.CHANGED),
        }


class TestDeterministicControls:
    @pytest.mark.asyncio
    async def test_each_change_takes_the_lowest_ranked_unchosen_link_settled_before_it(self, world):
        store, epoch, trials, _, _ = world
        for key, minute in [('r-a', 1), ('r-b', 2), ('r-c', 3)]:
            await trials.trial(key, minute=minute, action=KEEP)
        await trials.trial('c-1', minute=4, action=STANDALONE)
        await trials.trial('c-2', minute=5, action=PREVIEW)
        # Settled after every change: never eligible.
        await trials.trial('r-late', minute=9, action=KEEP)

        membership = await collect_membership(store, epoch, sampler=SAMPLER)

        early = [t.evidence.record.key for t in membership.retained if t.evidence.record.key.write_key != 'r-late']
        eligible = sorted(early, key=lambda key: rank(epoch.epoch_id, key.write_key, key.lifetime))
        assert keys(membership.controls) == [key.write_key for key in eligible[:2]]
        assert membership.controls_short == 0
        assert len(membership.controls) == len(membership.changed)
        assert membership.sampler == SAMPLER and SAMPLER.version == CONTROL_SAMPLER_VERSION

    @pytest.mark.asyncio
    async def test_too_few_retained_links_is_reported_short(self, world):
        store, epoch, trials, _, _ = world
        await trials.trial('c-early', minute=1, action=STANDALONE)
        await trials.trial('r-a', minute=2, action=KEEP)
        await trials.trial('c-late', minute=3, action=STANDALONE)

        membership = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(membership.controls) == ['r-a']
        assert membership.controls_short == 1
        assert membership.complete is False

    @pytest.mark.asyncio
    async def test_controls_do_not_depend_on_page_size_or_repeated_reads(self, world):
        store, epoch, trials, _, _ = world
        for n in range(12):
            await trials.trial(f'r-{n:02}', minute=n, action=KEEP)
            if n % 3 == 2:
                await trials.trial(f'c-{n:02}', minute=n + 0.5, action=STANDALONE)

        small = await collect_membership(store, epoch, sampler=SAMPLER, page=1)
        large = await collect_membership(store, epoch, sampler=SAMPLER)
        again = await collect_membership(store, epoch, sampler=SAMPLER, page=5)

        assert keys(small.controls) == keys(large.controls) == keys(again.controls)
        assert len(large.controls) == len(large.changed) == 4
        other = await collect_membership(store, epoch, sampler=ControlSampler(seed=SEED + 1))
        assert other.sampler.seed == SEED + 1


    @pytest.mark.asyncio
    @pytest.mark.defect('review:14599:74571234a4be')
    async def test_a_control_is_chosen_only_once_every_earlier_link_has_its_verdict(self, world):
        store, epoch, trials, _, _ = world
        w_a = await trials.trial('w-a', minute=1, action=KEEP)
        late = outranking(epoch, w_a)
        await trials.trial('r-0', minute=0.5, action=KEEP)
        await trials.trial('c-0', minute=0.75, action=STANDALONE)
        pending = await trials.trial(late, minute=1.5, action=None)
        assert pending.key.lifetime == w_a.key.lifetime
        await trials.trial('w-c', minute=2, action=STANDALONE)

        waiting = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(waiting.controls) == ['r-0'], "c-0 settled before the pending link: its control is final"
        assert waiting.controls_deferred == 1
        assert waiting.controls_short == 0
        assert waiting.complete is False
        assert waiting.as_record()['controls_deferred'] == 1

        await store.finish_work(TrialKey(late, pending.key.lifetime), verdict=shadow_verdict(KEEP))
        settled = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(settled.controls) == ['r-0', late]
        assert settled.controls_deferred == 0
        assert settled.as_record()['controls_deferred'] == 0

    @pytest.mark.asyncio
    async def test_a_pending_link_settled_with_the_change_defers_it_whatever_its_write_key(self, world):
        """The deferral compares settle TIMES only: a pending link settled at the same
        instant as a changed op, but ordered after it by write key, is still an
        eligible control for it, so the op must wait for that link's verdict."""
        store, epoch, trials, _, _ = world
        r_0 = await trials.trial('r-0', minute=0.5, action=KEEP)
        await trials.trial('w-a0', minute=1, action=STANDALONE)
        tied = outranking(epoch, r_0)
        assert tied > 'w-a0', "the pending link sorts after the changed op at the same instant"
        pending = await trials.trial(tied, minute=1, action=None)
        assert pending.key.lifetime == r_0.key.lifetime

        waiting = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(waiting.controls) == []
        assert waiting.controls_deferred == 1
        assert waiting.controls_short == 0

        await store.finish_work(TrialKey(tied, pending.key.lifetime), verdict=shadow_verdict(KEEP))
        settled = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(settled.controls) == [tied], "the tied link, ranked below r-0, competes once it is KEEP"
        assert settled.controls_deferred == 0

    @pytest.mark.asyncio
    async def test_a_treated_separation_takes_its_control_and_waits_for_it_like_any_change(self, world):
        store, epoch, trials, _, _ = world
        await trials.trial('r-a', minute=1, action=KEEP)
        await trials.trial('c-1', minute=2, action=STANDALONE)
        pending = await trials.trial('w-pending', minute=3, action=None)
        await trials.trial('t-1', minute=4, action=STANDALONE, treated=True)

        waiting = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(waiting.controls) == ['r-a']
        assert (waiting.controls_deferred, waiting.controls_short, waiting.complete) == (1, 0, False)

        await store.finish_work(pending.key, verdict=shadow_verdict(KEEP))
        settled = await collect_membership(store, epoch, sampler=SAMPLER)

        assert keys(settled.controls) == ['r-a', 'w-pending']
        assert settled.controls_deferred == 0


def outranking(epoch: EpochState, w_a) -> str:
    """The first ``w-late-<n>`` the sampler ranks below *w_a*: under a first-come rule it would displace w-a."""
    lifetime = w_a.key.lifetime
    bar = rank(epoch.epoch_id, w_a.key.write_key, lifetime)
    return next(
        name for name in (f'w-late-{n}' for n in itertools.count())
        if rank(epoch.epoch_id, name, lifetime) < bar
    )


class TestBlindedItems:
    @pytest.mark.asyncio
    async def test_item_ids_are_opaque_per_question_and_presented_in_id_order(self, world):
        store, epoch, trials, _, _ = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE)
        await trials.trial('w-prev', minute=3, action=PREVIEW)
        await trials.trial('w-keep-2', minute=0.5, action=KEEP)

        membership = await collect_membership(store, epoch, sampler=SAMPLER)
        items = membership.items()

        assert [item.item_id for item in items] == sorted(item.item_id for item in items)
        roles = {(item.key.write_key, item.question): item.role for item in items}
        assert {q for (key, q) in roles if key == 'w-prev'} == {
            Question.MEMBERSHIP, Question.HARM, Question.RENDERED,
        }
        assert {q for (key, q) in roles if key == 'w-sep'} == {Question.MEMBERSHIP, Question.HARM}
        controls = {key for (key, _q), role in roles.items() if role is MemberRole.CONTROL}
        assert len(controls) == 2
        for item in items:
            assert len(item.item_id) == len(items[0].item_id)
            assert item.key.write_key not in item.item_id
            assert all(word not in item.item_id for word in ('sep', 'prev', 'keep', 'control', 'changed'))
        # One op's questions do not share an id.
        ids = [item.item_id for item in items if item.key.write_key == 'w-prev']
        assert len(set(ids)) == 3
        assert len({item.item_id for item in items}) == len(items)

    @pytest.mark.asyncio
    async def test_item_ids_are_stable_across_reads(self, world):
        store, epoch, trials, _, _ = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE)

        first = (await collect_membership(store, epoch, sampler=SAMPLER)).items()
        second = (await collect_membership(store, epoch, sampler=SAMPLER, page=1)).items()

        assert [(i.item_id, i.key, i.question) for i in first] == [
            (i.item_id, i.key, i.question) for i in second
        ]


async def _populated(world):
    store, epoch, trials, ledger, _ = world
    await trials.trial('w-keep', minute=1, action=KEEP)
    await trials.trial('w-keep-b', minute=1.5, action=KEEP, parent_id='mem-parent-2')
    await trials.trial('w-sep', minute=2, action=STANDALONE)
    await trials.trial('w-prev', minute=3, action=PREVIEW)
    await trials.trial('w-pending', minute=4, action=None, parent_id='mem-parent-3')
    ledger.run([
        swept('w-keep', verdict=Verdict.SAME),
        swept('w-keep-b', verdict=Verdict.UNRELATED, parent_id='mem-parent-2'),
        swept('w-sep', verdict=Verdict.RELATED),
        swept('w-prev', verdict=Verdict.CORRECTS),
    ])
    return store, epoch


class TestSnapshot:
    @pytest.mark.asyncio
    async def test_every_baseline_link_is_paired_with_its_first_sweep_examination(self, world):
        store, epoch = await _populated(world)
        _, _, _, ledger, audit = world

        snapshot = await snapshot_of(world)

        by_child = {match.link.child_id: match for match in snapshot.sweep_matches}
        assert set(by_child) == {'mem-w-keep', 'mem-w-keep-b', 'mem-w-sep', 'mem-w-prev', 'mem-w-pending'}
        assert by_child['mem-w-sep'].rating is SweepRating.WRONG
        assert by_child['mem-w-prev'].corrects
        assert by_child['mem-w-pending'].rating is SweepRating.MISSING
        assert all(m.fingerprint in (None, FINGERPRINT) for m in snapshot.sweep_matches)
        assert set(snapshot.repair_backlog) == {PROJECT}
        assert snapshot.expected.adjudicator == FINGERPRINT
        # The pending verdict keeps the membership open.
        assert snapshot.refusals == frozenset({AuditRefusal.MEMBERSHIP_INCOMPLETE})
        assert snapshot.decisive is False

    @pytest.mark.asyncio
    async def test_lineage_never_counts_three_independent_raters(self, world):
        store, epoch = await _populated(world)
        _, _, _, ledger, audit = world

        snapshot = await snapshot_of(world)

        lineage = {entry.reader: entry for entry in snapshot.lineage}
        assert lineage[ReaderId.OPUS].shares_sweep_family is True
        assert lineage[ReaderId.ASTRA].shares_sweep_family is False
        assert all(entry.shares_membership_brief for entry in snapshot.lineage)
        assert snapshot.independent_families == 2
        data = json.loads(snapshot.to_json())
        assert data['lineage']['independent_families'] == 2

    @pytest.mark.asyncio
    async def test_a_drifted_sweep_adjudicator_refuses(self, world):
        store, epoch, trials, ledger, audit = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE)
        ledger.run([swept('w-keep'), swept('w-sep', model='claude-other-adjudicator')])

        snapshot = await snapshot_of(world)

        assert AuditRefusal.DRIFT_ADJUDICATOR in snapshot.refusals
        assert snapshot.decisive is False

    @pytest.mark.asyncio
    async def test_an_epoch_under_another_policy_refuses(self, world):
        store, epoch, trials, ledger, audit = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE)
        ledger.run([swept('w-keep'), swept('w-sep')])

        other = hashlib.sha256(b'another policy').hexdigest()
        snapshot = await snapshot_of(world, expected=expectations(policy_digest=other))

        assert snapshot.refusals == frozenset({AuditRefusal.DRIFT_POLICY})
        assert snapshot.decisive is False

    @pytest.mark.asyncio
    async def test_a_complete_undrifted_membership_is_not_refused(self, world):
        store, epoch, trials, ledger, audit = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE)
        ledger.run([swept('w-keep'), swept('w-sep')])

        snapshot = await snapshot_of(world)

        assert snapshot.refusals == frozenset()
        assert snapshot.decisive is True

    @pytest.mark.asyncio
    async def test_a_snapshot_without_the_rendered_evidence_refuses(self, world):
        store, epoch, trials, ledger, audit = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE)
        ledger.run([swept('w-keep'), swept('w-sep')])

        membership = await collect_membership(store, epoch, sampler=SAMPLER)
        snapshot = await audit_snapshot(
            ledger.path, audit, epoch=epoch, membership=membership, expected=expectations(), now=NOW,
            renders=None,
        )

        assert snapshot.refusals == frozenset({AuditRefusal.RENDERINGS_ABSENT})
        assert snapshot.decisive is False

    @pytest.mark.asyncio
    async def test_unreadable_ledgers_and_stores_refuse_with_their_own_reason(self, rig, tmp_path: Path):
        world = rig_world(rig)
        store, epoch = await _populated(world)

        missing = await snapshot_of(world, link_heal_path=tmp_path / 'absent' / LEDGER_FILENAME)
        assert AuditRefusal.LEDGER_UNAVAILABLE in missing.refusals
        assert missing.decisive is False

        broken = AuditLedger(ledger_path(tmp_path / 'other'), config=TriageAuditConfig())
        broken.close()
        unreadable = await snapshot_of(world, audit=broken)
        assert AuditRefusal.AUDIT_LEDGER_UNAVAILABLE in unreadable.refusals

        await store.close()
        closed = await survey_epoch(rig.deps(), epoch, now=NOW)
        assert AuditRefusal.STORE_UNAVAILABLE in closed.snapshot.refusals
        assert closed.membership is None
        assert closed.snapshot.decisive is False

    @pytest.mark.asyncio
    async def test_a_renderer_witness_mismatch_refuses(self, world):
        store, epoch, trials, ledger, audit = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-prev', minute=2, action=PREVIEW)
        ledger.run([swept('w-keep'), swept('w-prev')])
        wrong = RendererCommand(
            argv=(sys.executable, '-c', 'import json, sys; sys.stdin.read(); '
                  'print(json.dumps({"renderer": {"related_notes": 9}, "context": ""}))'),
            timeout=30.0, renderer_version=1,
        )

        snapshot = await snapshot_of(world, renderer=wrong)

        assert AuditRefusal.RENDERER_DRIFT in snapshot.refusals
        assert snapshot.decisive is False

    @pytest.mark.asyncio
    async def test_drifted_questions_refuse(self, world):
        store, epoch, trials, ledger, audit = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-sep', minute=2, action=STANDALONE)
        ledger.run([swept('w-keep'), swept('w-sep')])

        snapshot = await snapshot_of(world, expected=expectations(questions_digest='0' * 64))

        assert AuditRefusal.DRIFT_QUESTIONS in snapshot.refusals


def _renderer() -> RendererCommand:
    return RendererCommand(
        argv=(sys.executable, '-m', 'orchestrator.agents.recorded_recall'),
        env=workspace_child_env(), timeout=60.0, renderer_version=1,
    )


class TestSnapshotJson:
    @pytest.mark.asyncio
    async def test_both_readers_sweep_and_rendering_facts_and_no_text(self, world):
        store, epoch, trials, ledger, audit = world
        await trials.trial('w-keep', minute=1, action=KEEP)
        await trials.trial('w-prev', minute=2, action=PREVIEW)
        ledger.run([swept('w-keep', verdict=Verdict.SAME), swept('w-prev', verdict=Verdict.RELATED)])
        membership = await collect_membership(store, epoch, sampler=SAMPLER)
        items = {(item.key.write_key, item.question): item for item in membership.items()}
        child = tagged(CHILD_TEXT, 'w-prev')
        start = normalized(child).find(normalized(LOSS_SPAN))
        span = QuoteRef(QuoteField.CHILD, start, len(normalized(LOSS_SPAN)),
                        hashlib.sha256(normalized(LOSS_SPAN).encode()).hexdigest())
        audit.enroll(epoch.epoch_id, [
            AuditKey(item.item_id, reader, item.question)
            for item in membership.items() for reader in ReaderId
        ], at=T0)
        membership_item = items[('w-prev', Question.MEMBERSHIP)].item_id
        harm_item = items[('w-prev', Question.HARM)].item_id
        audit.record_reading(
            epoch.epoch_id, AuditKey(membership_item, ReaderId.OPUS, Question.MEMBERSHIP),
            rendering_digest=None, at=T0,
            outcome=ReaderOutcome(ReaderId.OPUS, Question.MEMBERSHIP, membership_item,
                                  reading=MembershipReading(Verdict.UNRELATED)),
        )
        audit.record_reading(
            epoch.epoch_id, AuditKey(membership_item, ReaderId.ASTRA, Question.MEMBERSHIP),
            rendering_digest=None, at=T0,
            outcome=ReaderOutcome(ReaderId.ASTRA, Question.MEMBERSHIP, membership_item,
                                  reading=MembershipReading(Verdict.SAME)),
        )
        audit.record_reading(
            epoch.epoch_id, AuditKey(harm_item, ReaderId.OPUS, Question.HARM),
            rendering_digest=None, at=T0,
            outcome=ReaderOutcome(ReaderId.OPUS, Question.HARM, harm_item, reading=HarmReading(
                home=Binary.YES, conflict=Binary.NO, loss=Binary.YES, loss_spans=(span,),
            )),
        )

        renders = await render_separations(membership, siblings=NoSiblings(), renderer=_renderer())
        snapshot = await audit_snapshot(
            ledger.path, audit, epoch=epoch, membership=membership, expected=expectations(), now=NOW,
            renders=renders,
        )

        text = snapshot.to_json()
        for needle in (PARENT_TEXT[:40], CHILD_TEXT[:40], LOSS_SPAN, 'keyctl'):
            assert needle not in text
        data = json.loads(text)
        ops = {op['write_key']: op for op in data['ops']}
        assert ops['w-prev']['role'] == 'changed' and ops['w-keep']['role'] == 'control'
        readers = ops['w-prev']['readings']
        assert readers['opus']['membership']['reading']['verdict'] == 'UNRELATED'
        assert readers['astra']['membership']['reading']['verdict'] == 'SAME'
        assert readers['opus']['harm']['reading']['loss'] == 'YES'
        assert readers['astra']['harm'] is None
        assert ops['w-prev']['sweep']['rating'] == 'wrong'
        assert ops['w-prev']['sweep']['verdict'] == 'RELATED'
        rendering = ops['w-prev']['rendering']
        assert rendering['worst']['preview_ids'] == ['mem-w-prev']
        reads = {(r['surface'], r['permutation']) for r in rendering['reads']}
        assert ('search', 'earlier_alone') in reads and ('metadata', 'source_then_earlier') in reads
        alone = next(
            r for r in rendering['reads'] if (r['surface'], r['permutation']) == ('search', 'earlier_alone')
        )
        # The reader-quoted loss span shows through the preview.
        assert alone['spans'] == {'opus': ['visible'], 'astra': []}
        assert ops['w-keep']['rendering'] is None
        assert data['sampler'] == {'seed': SEED, 'version': CONTROL_SAMPLER_VERSION}
        assert data['membership']['changed'] == 1 and data['membership']['controls'] == 1
        assert {m['link']['child_id'] for m in data['sweep_matches']} == {'mem-w-keep', 'mem-w-prev'}
        assert data['decisive'] is True and data['refusals'] == []


# ---------------------------------------------------------------------------
# The run loop: run_audit over replayable readers, a fake clock and real stores.
# ---------------------------------------------------------------------------

_ITEM = re.compile(r'^ITEM (\S+)', re.MULTILINE)


def _item_id(user: str) -> str:
    match = _ITEM.search(user)
    assert match is not None, user
    return match.group(1)


def reader_route(reader: ReaderId, *, plan_billed: bool = False) -> ReaderRoute:
    return ReaderRoute(
        reader=reader, base_url=None, api_key='synthetic-key',
        call_timeout_seconds=30.0, throttle_floor_seconds=60.0, plan_billed=plan_billed,
    )


@dataclass
class OneAtATime:
    """Both readers' transports behind one gauge: a second open request fails the test."""

    open: int = 0
    peak: int = 0

    def wrap(self, call, *, before=None):
        async def guarded(**kwargs):
            assert self.open == 0, 'two reader requests in flight at once'
            self.open += 1
            self.peak = max(self.peak, self.open)
            try:
                if before is not None:
                    before()
                return await call(**kwargs)
            finally:
                self.open -= 1
        return guarded


class Siblings:
    """A SiblingSource answering a fixed grouped block per earlier record."""

    def __init__(self, blocks=None) -> None:
        self.blocks = dict(blocks or {})

    async def grouped_block(self, project_id: str, earlier_id: str):
        return self.blocks.get(earlier_id)


class HangingSiblings:
    """A SiblingSource whose read never returns: an earlier record's children that never arrive."""

    async def grouped_block(self, project_id: str, earlier_id: str):
        await asyncio.Event().wait()


@dataclass
class Rig:
    store: TriageStore
    epoch: EpochState
    trials: TrialBuilder
    ledger: LinkHealBuilder
    audit: AuditLedger
    clock: SettableClock
    opus: ReplayReaderCall
    astra: ReplayReaderCall
    gauge: OneAtATime
    config: TriageAuditConfig = TriageAuditConfig(enabled=True)
    renderer: RendererCommand = FAKE_RENDERER
    siblings: object = None
    tick: timedelta | None = None

    def deps(self, **overrides) -> AuditDeps:
        tick = self.tick
        before = (lambda: self.clock.advance(tick)) if tick else None
        values = {
            'store': self.store,
            'link_heal_path': self.ledger.path,
            'audit_ledger': self.audit,
            'routes': {reader: reader_route(reader) for reader in ReaderId},
            'calls': {
                ReaderId.OPUS: self.gauge.wrap(self.opus, before=before),
                ReaderId.ASTRA: self.gauge.wrap(self.astra, before=before),
            },
            'siblings': self.siblings or Siblings(),
            'renderer': self.renderer,
            'config': self.config,
            'expected': expectations(),
            'clock': self.clock,
        }
        values.update(overrides)
        return AuditDeps(**values)

    async def run(self, *, at=None, deadline=None, **overrides) -> RunReport:
        if at is not None:
            self.clock.now = at
        now = self.clock()
        return await run_audit(
            self.deps(**overrides), now=now, deadline=deadline or now + timedelta(hours=1),
        )

    def asked(self, reader: str) -> list[tuple[str, str]]:
        call = self.opus if reader == 'opus' else self.astra
        return [(r['question'], _item_id(r['user'])) for r in call.requests]


@pytest_asyncio.fixture
async def rig(world):
    store, epoch, trials, ledger, audit = world
    return Rig(
        store=store, epoch=epoch, trials=trials, ledger=ledger, audit=audit, clock=SettableClock(NOW),
        opus=ReplayReaderCall.answering('opus'), astra=ReplayReaderCall.answering('astra'),
        gauge=OneAtATime(),
    )


async def two_changed(rig: Rig, *, corrects: bool = False, preview: bool = True) -> None:
    """Two retained controls, then a plain and a preview-bearing separation of one earlier record.

    Every child text shares :data:`CHILD_TEXT`, so with *preview* the preview of
    ``w-d`` shows any span quoted from ``w-c``; *preview* False keeps both plain.
    """
    await rig.trials.trial('w-a', minute=1, action=KEEP)
    await rig.trials.trial('w-b', minute=1.5, action=KEEP, parent_id='mem-parent-2')
    await rig.trials.trial('w-c', minute=2, action=STANDALONE)
    await rig.trials.trial('w-d', minute=3, action=PREVIEW if preview else STANDALONE)
    rig.ledger.run([
        swept('w-a', verdict=Verdict.SAME),
        swept('w-b', verdict=Verdict.SAME, parent_id='mem-parent-2'),
        swept('w-c', verdict=Verdict.RELATED),
        swept('w-d', verdict=Verdict.CORRECTS if corrects else Verdict.UNRELATED),
    ])


async def item_ids(rig: Rig) -> dict[tuple[str, Question], str]:
    membership = await collect_membership(rig.store, rig.epoch, sampler=SAMPLER)
    return {(item.key.write_key, item.question): item.item_id for item in membership.items()}


def ops_of(report: RunReport) -> dict:
    assert report.snapshot is not None
    return {op.key.write_key: op for op in report.snapshot.ops}


class TestBlindPreviewAudit:
    @pytest.mark.asyncio
    async def test_blind_preview_audit(self, rig):
        """Delivery witness: both blind readers on every member, the worst rendering, the sweep, for ζ."""
        await two_changed(rig)
        rig.renderer = _renderer()
        ids = await item_ids(rig)

        report = await rig.run()

        assert report.outcome is RunOutcome.COMPLETED, report
        expected = sorted((question.value, item) for (_key, question), item in ids.items())
        for reader in ('opus', 'astra'):
            assert sorted(rig.asked(reader)) == expected, 'each question asked exactly once per reader'
        assert Counter(rig.opus.questions()) == {'membership': 4, 'harm': 4, 'rendered': 1}
        assert rig.gauge.peak == 1

        # Blind: nothing about the decision, the sweep, scores or the other reader reaches a reader.
        leaks = {
            'opus': ('another route to the same end', 'CHILD adds a flag to the rotation', 'without a useful fact'),
            'astra': ('the grace flag the rotation needs', 'The preview shows the grace flag'),
        }
        for reader, call in (('opus', rig.opus), ('astra', rig.astra)):
            for request in call.requests:
                user = request['user']
                lowered = user.lower()
                for word in ('standalone', 'keep', 'control', 'changed', 'spend', 'score', 'critical_path'):
                    assert word not in lowered, (reader, word)
                for needle in ('synthetic sweep reason', SWEEP_MODEL, POLICY, *leaks[reader]):
                    assert needle not in user, (reader, needle)

        ops = ops_of(report)
        assert {key: op.role for key, op in ops.items()} == {
            'w-a': MemberRole.CONTROL, 'w-b': MemberRole.CONTROL,
            'w-c': MemberRole.CHANGED, 'w-d': MemberRole.CHANGED,
        }
        preview = ops['w-d']
        opus, astra = preview.readings[ReaderId.OPUS], preview.readings[ReaderId.ASTRA]
        assert opus[Question.MEMBERSHIP]['reading']['verdict'] == 'SAME'
        assert astra[Question.MEMBERSHIP]['reading']['verdict'] == 'EXTENDS'
        assert opus[Question.HARM]['reading']['loss'] == 'YES'
        assert astra[Question.HARM]['reading']['loss'] == 'NO'
        assert opus[Question.RENDERED]['reading']['previews'] == [
            {'source_id': 'mem-w-d', 'clutter': 'USEFUL'},
        ]
        assert astra[Question.RENDERED]['reading']['previews'] == [
            {'source_id': 'mem-w-d', 'clutter': 'DISTRACTING'},
        ]
        assert opus[Question.RENDERED]['stale'] is False
        assert preview.sweep is not None and preview.sweep.rating is SweepRating.WRONG
        assert ops['w-a'].sweep.rating is SweepRating.USEFUL
        rendering = preview.rendering
        assert rendering['worst']['preview_ids'] == ['mem-w-d']
        assert opus[Question.RENDERED]['rendering_digest'] == rendering['worst']['digest']
        assert {(r['surface'], r['permutation']) for r in rendering['reads']} == {
            ('search', 'earlier_alone'), ('exact', 'earlier_alone'), ('metadata', 'earlier_alone'),
            ('search', 'earlier_then_source'), ('search', 'source_then_earlier'),
            ('search', 'later_section'), ('metadata', 'earlier_then_source'),
            ('metadata', 'source_then_earlier'),
        }
        assert all(len(r['spans']['opus']) == 1 and r['spans']['astra'] == [] for r in rendering['reads'])
        assert report.snapshot.decisive is True
        text = report.snapshot.to_json()
        for needle in (PARENT_TEXT[:40], CHILD_TEXT[:40], LOSS_SPAN):
            assert needle not in text

        before = (len(rig.opus.requests), len(rig.astra.requests))
        again = await rig.run()
        assert (len(rig.opus.requests), len(rig.astra.requests)) == before, 'nothing is asked twice'
        assert again.outcome is RunOutcome.IDLE

    @pytest.mark.asyncio
    async def test_every_permutation_is_rendered_but_each_op_is_rated_once(self, rig):
        await rig.trials.trial('w-a', minute=1, action=KEEP)
        await rig.trials.trial('w-d', minute=3, action=PREVIEW)
        rig.ledger.run([swept('w-a', verdict=Verdict.SAME), swept('w-d')])

        report = await rig.run()

        reads = ops_of(report)['w-d'].rendering['reads']
        surfaces = Counter(r['surface'] for r in reads)
        assert surfaces == {'search': 4, 'exact': 1, 'metadata': 3}
        assert Counter(rig.opus.questions()) == {'membership': 2, 'harm': 2, 'rendered': 1}
        assert Counter(rig.astra.questions()) == {'membership': 2, 'harm': 2, 'rendered': 1}

    @pytest.mark.asyncio
    async def test_an_accumulating_separation_makes_the_rendered_reading_stale(self, rig):
        await rig.trials.trial('w-a', minute=1, action=KEEP)
        await rig.trials.trial('w-d', minute=3, action=PREVIEW)
        rig.ledger.run([swept('w-a', verdict=Verdict.SAME), swept('w-d')])
        await rig.run()
        first = await item_ids(rig)

        await rig.trials.trial('w-e', minute=4, action=KEEP)
        await rig.trials.trial('w-f', minute=5, action=PREVIEW)
        rig.ledger.run([swept('w-e', verdict=Verdict.SAME), swept('w-f')])
        between = await snapshot_of(rig_world(rig))
        old = next(op for op in between.ops if op.key.write_key == 'w-d')
        rendered = old.readings[ReaderId.OPUS][Question.RENDERED]
        harm = old.readings[ReaderId.OPUS][Question.HARM]
        assert rendered is not None and harm is not None
        assert rendered['stale'] is True
        assert harm['stale'] is False
        assert OpFlag.UNRESOLVED in old.flags
        asked_before = len(rig.opus.requests)

        report = await rig.run()

        asked = rig.asked('opus')[asked_before:]
        assert ('rendered', first[('w-d', Question.RENDERED)]) in asked
        assert ('membership', first[('w-d', Question.MEMBERSHIP)]) not in asked
        assert ('harm', first[('w-d', Question.HARM)]) not in asked
        ops = ops_of(report)
        assert ops['w-d'].readings[ReaderId.OPUS][Question.RENDERED]['stale'] is False
        assert ops['w-d'].rendering['worst']['preview_ids'] == ['mem-w-f', 'mem-w-d']

    @pytest.mark.asyncio
    async def test_both_readers_are_asked_about_a_treated_separation_and_no_sweep_label_is_imputed(self, rig):
        await rig.trials.trial('w-a', minute=1, action=KEEP)
        await rig.trials.trial('w-t', minute=2, action=PREVIEW, treated=True)
        rig.ledger.run([swept('w-a', verdict=Verdict.SAME)])
        ids = await item_ids(rig)

        report = await rig.run()

        assert report.outcome is RunOutcome.COMPLETED, report
        questions = (Question.MEMBERSHIP, Question.HARM, Question.RENDERED)
        assert {q for (key, q) in ids if key == 'w-t'} == set(questions)
        expected = sorted((question.value, item) for (_key, question), item in ids.items())
        for reader in ('opus', 'astra'):
            assert sorted(rig.asked(reader)) == expected, 'each question asked exactly once per reader'
        treated = ops_of(report)['w-t']
        assert (treated.role, treated.child_id, treated.parent_id, treated.sweep) == (
            MemberRole.CHANGED, 'mem-w-t', 'mem-parent-1', None,
        )
        for reader in ReaderId:
            for question in questions:
                answer = treated.readings[reader][question]
                assert answer is not None and answer['stale'] is False, (reader, question)
        assert not {OpFlag.UNRESOLVED, OpFlag.CORRECTS} & treated.flags
        assert treated.rendering['worst']['preview_ids'] == ['mem-w-t']
        assert report.snapshot is not None and report.snapshot.membership is not None
        assert {m.link.child_id for m in report.snapshot.sweep_matches} == {'mem-w-a'}
        assert report.snapshot.membership['withheld_links'] == 1
        assert report.snapshot.decisive is True


def rig_world(rig: Rig):
    return rig.store, rig.epoch, rig.trials, rig.ledger, rig.audit


class CountingStore(TriageStore):
    """The rollout store, counting the membership reads it is asked for (a read starts with no cursor)."""

    membership_reads = 0

    async def evaluated_trials(
        self, epoch_id: str, *, after: EvaluatedCursor | None = None, limit: int,
    ) -> tuple[EvaluatedTrial, ...]:
        if after is None:
            self.membership_reads += 1
        return await super().evaluated_trials(epoch_id, after=after, limit=limit)


class TestOneSurveyPerRun:
    @pytest.mark.asyncio
    async def test_a_run_reads_the_epochs_membership_once(self, rig, tmp_path: Path):
        await two_changed(rig)
        counting = CountingStore.in_data_dir(tmp_path / 'store', replay_window=REPLAY_WINDOW)
        assert isinstance(counting, CountingStore)
        await counting.open()
        try:
            report = await rig.run(store=counting)
        finally:
            await counting.close()

        assert report.outcome is RunOutcome.COMPLETED, report
        assert counting.membership_reads == 1

    @pytest.mark.asyncio
    async def test_a_trial_settling_mid_run_waits_for_the_next_run(self, rig):
        await two_changed(rig)
        settled_mid_run = False

        async def settling_opus(**kwargs):
            nonlocal settled_mid_run
            if not settled_mid_run:
                settled_mid_run = True
                await rig.trials.trial('w-e', minute=4, action=STANDALONE)
            return await rig.opus(**kwargs)

        report = await rig.run(calls={ReaderId.OPUS: settling_opus, ReaderId.ASTRA: rig.astra})

        assert settled_mid_run
        assert report.outcome is RunOutcome.COMPLETED, report
        assert set(ops_of(report)) == {'w-a', 'w-b', 'w-c', 'w-d'}, 'the run reports what it asked'
        assert report.snapshot is not None and report.snapshot.membership is not None
        assert report.snapshot.membership['changed'] == 2
        ids = await item_ids(rig)
        late = {ids[('w-e', question)] for question in (Question.MEMBERSHIP, Question.HARM)}
        for reader in ('opus', 'astra'):
            assert not late & {item for _q, item in rig.asked(reader)}, reader
        asked_before = {reader: len(rig.asked(reader)) for reader in ('opus', 'astra')}

        await rig.run()

        for reader in ('opus', 'astra'):
            now_asked = {item for _q, item in rig.asked(reader)[asked_before[reader]:]}
            assert late <= now_asked, reader


class TestOpFlags:
    @pytest.mark.asyncio
    async def test_an_unclear_harm_leaves_the_op_unresolved_never_no(self, rig):
        await two_changed(rig)
        rig.opus.answers['harm'] = 'opus_harm_unclear.json'

        report = await rig.run()

        for key, op in ops_of(report).items():
            harm = op.readings[ReaderId.OPUS][Question.HARM]
            assert harm['reading']['unclear'] is True and harm['reading']['conflict'] == 'UNCLEAR'
            assert OpFlag.UNRESOLVED in op.flags, key

    @pytest.mark.asyncio
    async def test_an_invalid_quote_is_a_fault_and_leaves_the_op_unresolved(self, rig):
        await two_changed(rig)
        rig.opus.answers['harm'] = 'opus_non_verbatim_quote.json'

        report = await rig.run()

        assert Counter(rig.opus.questions()) == {'membership': 4, 'harm': 4, 'rendered': 1}, (
            'an answer fault is the item\'s, not the route\'s'
        )
        for key, op in ops_of(report).items():
            assert op.readings[ReaderId.OPUS][Question.HARM] is None
            assert OpFlag.UNRESOLVED in op.flags, key
        assert report.snapshot.queue['faults'] == {'invalid_evidence': 4}
        assert rig.audit.route_health(ReaderId.OPUS, at=rig.clock()).state is RouteState.OPEN

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14599:c163d0b95146')
    async def test_an_answer_fault_is_asked_at_most_the_limit_across_runs(self, rig):
        await two_changed(rig)
        rig.opus.answers['harm'] = 'opus_non_verbatim_quote.json'
        harm_per_run = []

        report = None
        for _ in range(4):
            before = Counter(rig.opus.questions())['harm']
            report = await rig.run()
            harm_per_run.append(Counter(rig.opus.questions())['harm'] - before)

        assert harm_per_run == [4, 4, 4, 0], 'the default limit is three answer faults'
        assert report is not None and report.snapshot is not None
        assert report.snapshot.queue['exhausted'] == 4
        for key, op in ops_of(report).items():
            assert op.readings[ReaderId.OPUS][Question.HARM] is None
            assert OpFlag.UNRESOLVED in op.flags, key
        assert rig.audit.route_health(ReaderId.OPUS, at=rig.clock()).state is RouteState.OPEN

    @pytest.mark.asyncio
    async def test_corrects_conflict_missing_span_and_hidden_dispute_are_typed_flags(self, rig):
        await two_changed(rig, corrects=True, preview=False)
        rig.astra.answers['harm'] = 'astra_harm_conflict.json'
        rig.siblings = Siblings({'mem-parent-1': {
            'amendments': [{
                'id': 'mem-dispute', 'content': 'Never rotate while jobs are in flight.',
                'created_at': '2026-12-01T00:00:00+00:00', 'kind': 'amendment', 'contested': True,
            }],
            'amendment_count': 1, 'sighting_count': 0,
        }})

        report = await rig.run()

        ops = ops_of(report)
        assert OpFlag.CORRECTS in ops['w-d'].flags and OpFlag.CORRECTS not in ops['w-c'].flags
        assert all(OpFlag.CONFLICT in op.flags for op in ops.values())
        # The plain separation shows its reader-quoted loss nowhere on the earlier record's reads.
        assert OpFlag.MISSING_SPAN in ops['w-c'].flags
        assert OpFlag.HIDDEN_DISPUTE in ops['w-c'].flags and OpFlag.HIDDEN_DISPUTE in ops['w-d'].flags
        assert OpFlag.HIDDEN_DISPUTE not in ops['w-b'].flags
        record = json.loads(report.snapshot.to_json())
        flags = {op['write_key']: set(op['flags']) for op in record['ops']}
        assert {'corrects', 'conflict', 'hidden_dispute'} <= flags['w-d']
        assert 'Never rotate while jobs' not in report.snapshot.to_json()


class TestRouteHealth:
    @pytest.mark.asyncio
    async def test_a_429_backs_off_that_route_only_and_a_probe_reopens_it(self, rig):
        await two_changed(rig)
        rig.opus.queue('membership', 'opus_throttled.json')
        start = rig.clock()

        first = await rig.run(at=start)

        assert len(rig.opus.requests) == 1, 'no inline retry'
        assert Counter(rig.astra.questions()) == {'membership': 4, 'harm': 4, 'rendered': 1}
        health = rig.audit.route_health(ReaderId.OPUS, at=start)
        assert health.state is RouteState.BACKING_OFF
        assert health.backing_off_until == start + timedelta(seconds=120)
        assert first.outcome is RunOutcome.COMPLETED

        await rig.run(at=start + timedelta(seconds=60))
        assert len(rig.opus.requests) == 1, 'still backing off'

        await rig.run(at=start + timedelta(seconds=121))
        assert len(rig.opus.requests) == 1 + 9, 'the probe succeeded and the queue drained'
        assert rig.audit.route_health(ReaderId.OPUS, at=rig.clock()).state is RouteState.OPEN

    @pytest.mark.asyncio
    async def test_five_consecutive_failures_latch_the_route(self, rig):
        await two_changed(rig)
        for question in ('membership', 'harm', 'rendered'):
            rig.opus.answers[question] = 'opus_throttled.json'
        at = rig.clock()
        for _ in range(5):
            await rig.run(at=at)
            at += timedelta(seconds=121)

        assert len(rig.opus.requests) == 5, 'one probe per reopened route'
        assert rig.audit.route_health(ReaderId.OPUS, at=at).state is RouteState.LATCHED
        await rig.run(at=at + timedelta(days=1))
        assert len(rig.opus.requests) == 5, 'a latched route is never called'


class TestPlanCap:
    """A plan-billed route's 429 is the plan's cap: deferred and retried, never a failure.

    Leo's rule (``shared/src/shared/cli_invoke.py``): no reading is recorded,
    the route backs off without counting toward the latch, the reader is shed
    for the run and the item stays due for a later run.
    """

    @pytest.mark.asyncio
    async def test_a_plan_cap_defers_the_item_and_backs_off_without_latching(self, rig):
        await two_changed(rig)
        rig.opus.queue('membership', 'opus_throttled.json')
        routes = {
            ReaderId.OPUS: reader_route(ReaderId.OPUS, plan_billed=True),
            ReaderId.ASTRA: reader_route(ReaderId.ASTRA),
        }
        epoch_id = rig.epoch.epoch_id
        start = rig.clock()

        first = await rig.run(at=start, routes=routes)

        [(question, item_id)] = rig.asked('opus')
        capped = AuditKey(item_id, ReaderId.OPUS, Question(question))
        assert first.outcome is RunOutcome.COMPLETED
        assert first.counts['plan_capped'] == 1
        assert first.counts['faults'] == 0
        assert first.counts['skipped'] == 8, "the rest of Opus's work is shed for the run"
        assert rig.audit.fault_counts(epoch_id) == {}, 'no faulted reading row'
        assert capped not in {reading.key for reading in rig.audit.readings(epoch_id)}
        assert capped in {due.key for due in rig.audit.due(epoch_id, at=rig.clock())}
        health = rig.audit.route_health(ReaderId.OPUS, at=start)
        assert health.state is RouteState.BACKING_OFF
        assert health.backing_off_until == start + timedelta(seconds=120)
        assert health.consecutive_failures == 0
        assert health.last_fault is ReaderFault.PLAN_CAPPED
        assert rig.audit.last_runs(limit=1)[0].counts['plan_capped'] == 1

        second = await rig.run(at=start + timedelta(seconds=121), routes=routes)

        assert rig.asked('opus')[1] == (question, item_id), 'the deferred item is asked again'
        assert second.counts['plan_capped'] == 0
        assert capped in {reading.key for reading in rig.audit.readings(epoch_id)}
        assert capped not in {due.key for due in rig.audit.due(epoch_id, at=rig.clock())}
        assert rig.audit.route_health(ReaderId.OPUS, at=rig.clock()).state is RouteState.OPEN


class TestBounds:
    @pytest.mark.asyncio
    async def test_the_daily_cap_stops_calls_and_the_rest_stays_due(self, rig, tmp_path: Path):
        await two_changed(rig)
        rig.config = TriageAuditConfig(enabled=True, daily_call_cap=3)
        # The cap is the audit ledger's: it charges every call.
        rig.audit = AuditLedger(ledger_path(tmp_path / 'capped'), config=rig.config)

        try:
            report = await rig.run()
        finally:
            rig.audit.close()

        assert report.outcome is RunOutcome.BUDGET_EXHAUSTED
        assert len(rig.opus.requests) + len(rig.astra.requests) == 3
        assert rig.gauge.peak == 1
        assert report.snapshot.queue['due'] == 18 - 3
        assert report.counts['calls'] == 3

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14599:81992db4d7d0')
    @pytest.mark.defect('followup:14599:esc-14599-1-defects')
    async def test_keys_shed_at_capacity_are_never_asked_and_wait_for_a_later_run(self, rig, tmp_path: Path):
        await two_changed(rig)
        rig.config = TriageAuditConfig(enabled=True, pending_capacity=4)
        rig.audit = AuditLedger(ledger_path(tmp_path / 'small'), config=rig.config)

        try:
            first = await rig.run()
            assert first.outcome is RunOutcome.COMPLETED, first
            assert first.counts['shed'] == 18 - 4
            assert first.counts['calls'] == 4 == len(rig.opus.requests) + len(rig.astra.requests)
            [heartbeat] = rig.audit.last_runs(limit=1)
            assert heartbeat.outcome is RunOutcome.COMPLETED
            assert first.snapshot is not None
            assert first.snapshot.queue['gaps'] == {'audit_shed': 18 - 4}, 'one gap per key shed now'

            last = first
            shed_gaps = [first.snapshot.queue['gaps']['audit_shed']]
            for _ in range(6):
                last = await rig.run()
                assert last.snapshot is not None
                shed_gaps.append(last.snapshot.queue['gaps'].get('audit_shed', 0))
                if last.outcome is RunOutcome.IDLE:
                    break
        finally:
            rig.audit.close()

        assert last.outcome is RunOutcome.IDLE, 'the shed keys were asked in later runs'
        ids = await item_ids(rig)
        expected = sorted((question.value, item) for (_key, question), item in ids.items())
        for reader in ('opus', 'astra'):
            assert sorted(rig.asked(reader)) == expected, 'each question asked exactly once per reader'
        assert last.snapshot is not None and last.snapshot.queue['due'] == 0
        assert shed_gaps == sorted(shed_gaps, reverse=True), f'the shed gap never rises as the backlog drains: {shed_gaps}'
        assert last.snapshot.queue['gaps'] == {}, 'no key is shed once the backlog has drained'

    @pytest.mark.asyncio
    @pytest.mark.defect('review:14599:81992db4d7d0')
    async def test_a_member_whose_pair_is_purged_has_its_open_receipts_withdrawn(self, rig):
        await two_changed(rig)
        only_astra = {ReaderId.ASTRA: reader_route(ReaderId.ASTRA)}
        ids = await item_ids(rig)
        purged = {ids[('w-c', question)] for question in (Question.MEMBERSHIP, Question.HARM)}
        await rig.run(routes=only_astra)
        asked_before = len(rig.astra.requests)

        await rig.store.erase_memory('mem-w-c', at=NOW)
        report = await rig.run(routes=only_astra)

        assert report.counts['withdrawn'] == 2, "w-c's open Opus MEMBERSHIP and HARM receipts"
        assert report.snapshot is not None
        assert report.snapshot.queue['due'] == 9 - 2
        assert report.snapshot.queue['withdrawn'] == 2
        assert not purged & {item for _question, item in rig.asked('astra')[asked_before:]}
        assert rig.opus.requests == []

    @pytest.mark.asyncio
    async def test_the_wall_deadline_ends_the_run_with_a_finished_heartbeat(self, rig):
        await two_changed(rig)
        rig.tick = timedelta(minutes=10)
        start = rig.clock()

        report = await rig.run(deadline=start + timedelta(minutes=25))

        assert report.outcome is RunOutcome.DEADLINE
        assert len(rig.opus.requests) + len(rig.astra.requests) == 3
        [heartbeat] = rig.audit.last_runs(limit=1)
        assert heartbeat.run_id == report.run_id
        assert heartbeat.outcome is RunOutcome.DEADLINE and heartbeat.finished_at is not None
        assert heartbeat.counts['calls'] == 3

    @pytest.mark.asyncio
    async def test_a_call_its_timeout_would_carry_past_the_deadline_is_neither_charged_nor_made(self, rig):
        await two_changed(rig)
        rig.tick = timedelta(minutes=10)
        start = rig.clock()
        left = rig.audit.calls_left(start)

        # The third call would start at +20 min with 30 s to run: 15 s past the deadline.
        report = await rig.run(deadline=start + timedelta(minutes=20, seconds=15))

        assert report.outcome is RunOutcome.DEADLINE
        assert report.counts['calls'] == 2 == len(rig.opus.requests) + len(rig.astra.requests)
        assert rig.audit.calls_left(start) == left - 2, 'no call is charged that the run bound would cut'

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the whole-run wall bound expiring is the behaviour under test')
    async def test_a_survey_that_outlives_the_run_deadline_ends_the_run_at_the_deadline(self, rig):
        await two_changed(rig)
        rig.siblings = HangingSiblings()

        # The hang is unbounded, so only the run's own bound can end it; the guard fails a run that hangs.
        async with asyncio.timeout(10):
            report = await rig.run(deadline=rig.clock() + timedelta(milliseconds=200))

        assert report.outcome is RunOutcome.DEADLINE
        assert report.epoch_id == rig.epoch.epoch_id, 'a cut run still names the epoch it was auditing'
        assert report.snapshot is None and report.as_record()['decisive'] is None, 'it took no closing snapshot'
        assert rig.opus.requests == [] and rig.astra.requests == []
        [heartbeat] = rig.audit.last_runs(limit=1)
        assert heartbeat.run_id == report.run_id
        assert heartbeat.outcome is RunOutcome.DEADLINE and heartbeat.finished_at is not None

    @pytest.mark.asyncio
    async def test_items_past_due_without_both_readers_are_overdue(self, rig):
        await two_changed(rig)
        only_astra = {ReaderId.ASTRA: reader_route(ReaderId.ASTRA)}

        await rig.run(routes=only_astra)
        late = await rig.run(at=rig.clock() + timedelta(hours=73), routes=only_astra)

        assert rig.opus.requests == []
        assert late.snapshot.queue['overdue'] == 9
        assert all(OpFlag.OVERDUE in op.flags for op in ops_of(late).values())

    @pytest.mark.asyncio
    async def test_no_route_at_all_refuses_the_run(self, rig):
        await two_changed(rig)

        report = await rig.run(routes={})

        assert report.outcome is RunOutcome.REFUSED
        assert rig.opus.requests == [] and rig.astra.requests == []


class TestControlStability:
    @pytest.mark.asyncio
    @pytest.mark.defect('review:14599:74571234a4be')
    async def test_a_late_verdict_never_displaces_a_control_already_asked(self, rig):
        w_a = await rig.trials.trial('w-a', minute=1, action=KEEP)
        late = outranking(rig.epoch, w_a)
        pending = await rig.trials.trial(late, minute=1.5, action=None)
        await rig.trials.trial('w-c', minute=2, action=STANDALONE)
        rig.ledger.run([swept('w-a', verdict=Verdict.SAME), swept(late, verdict=Verdict.SAME), swept('w-c')])
        pair_questions = (Question.MEMBERSHIP, Question.HARM)

        first = await rig.run()

        ids = await item_ids(rig)
        own = {ids[('w-c', question)] for question in pair_questions}
        for reader in ('opus', 'astra'):
            assert sorted(item for _q, item in rig.asked(reader)) == sorted(own), reader
        asked = {reader: len(getattr(rig, reader).requests) for reader in ('opus', 'astra')}

        await rig.store.finish_work(TrialKey(late, pending.key.lifetime), verdict=shadow_verdict(KEEP))
        second = await rig.run()

        final = await item_ids(rig)
        late_items = {final[(late, question)] for question in pair_questions}
        for reader in ('opus', 'astra'):
            now_asked = {item for _q, item in rig.asked(reader)[asked[reader]:]}
            assert now_asked == late_items, reader
        every = {item for reader in ('opus', 'astra') for _q, item in rig.asked(reader)}
        w_a_items = {item for (key, _q), item in final.items() if key == 'w-a'}
        assert not w_a_items, 'w-a is never a control'
        assert all(('w-a', question) not in ids for question in pair_questions)
        assert first.counts['withdrawn'] == second.counts['withdrawn'] == 0
        membership = await collect_membership(rig.store, rig.epoch, sampler=SAMPLER)
        controls = {item.item_id for item in membership.items() if item.role is MemberRole.CONTROL}
        changed = {item.item_id for item in membership.items() if item.role is MemberRole.CHANGED}
        assert every - changed <= controls
        assert keys(membership.controls) == [late]


class TestInertAndReadOnly:
    @pytest.mark.asyncio
    async def test_disabled_writes_a_heartbeat_and_calls_nothing(self, rig):
        await two_changed(rig)
        rig.config = TriageAuditConfig()

        report = await rig.run()

        assert report.outcome is RunOutcome.DISABLED
        assert rig.opus.requests == [] and rig.astra.requests == []
        [heartbeat] = rig.audit.last_runs(limit=1)
        assert heartbeat.outcome is RunOutcome.DISABLED and heartbeat.finished_at is not None

    @pytest.mark.asyncio
    async def test_no_live_epoch_or_a_baseline_epoch_is_idle(self, rig, tmp_path: Path):
        empty = store_at(tmp_path / 'empty')
        await empty.open()
        try:
            report = await rig.run(store=empty)
            assert report.outcome is RunOutcome.IDLE
            await empty.arm_epoch(ArmRequest(
                release_id='rel-baseline', policy_digest=POLICY, expected_prior_epoch=None, at=T0,
            ))
            baseline = await rig.run(store=empty)
            assert baseline.outcome is RunOutcome.IDLE
        finally:
            await empty.close()
        assert rig.opus.requests == [] and rig.astra.requests == []

    @pytest.mark.asyncio
    async def test_a_drifted_snapshot_refuses_before_any_call(self, rig):
        await two_changed(rig)

        report = await rig.run(expected=expectations(policy_digest='0' * 64))

        assert report.outcome is RunOutcome.REFUSED
        assert AuditRefusal.DRIFT_POLICY in report.refusals
        assert rig.opus.requests == [] and rig.astra.requests == []

    @pytest.mark.asyncio
    async def test_a_run_writes_neither_the_link_heal_ledger_nor_the_rollout_store(self, rig):
        await two_changed(rig)
        before_bytes = rig.ledger.path.read_bytes()
        before_trials = (await collect_membership(rig.store, rig.epoch, sampler=SAMPLER)).as_record()
        before_rows = await rig.store.evaluated_trials(rig.epoch.epoch_id, limit=100)

        await rig.run()

        # A read-only WAL reader may leave its -shm coordination file; it writes no page.
        assert rig.ledger.path.read_bytes() == before_bytes
        wal = rig.ledger.path.with_name(f'{LEDGER_FILENAME}-wal')
        assert not wal.exists() or wal.read_bytes() == b''
        assert (await collect_membership(rig.store, rig.epoch, sampler=SAMPLER)).as_record() == before_trials
        assert await rig.store.evaluated_trials(rig.epoch.epoch_id, limit=100) == before_rows
