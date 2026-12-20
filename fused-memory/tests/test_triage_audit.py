"""The blind preview audit: who is audited, what the sweep said, and what ζ is handed (PRD write-triage-shadow §4, leaf ε).

Membership half: ``maintenance/triage_audit.py`` over a real TriageStore
holding settled trials with ShadowVerdicts and frozen pairs, a real
``link_heal.db`` written through LinkHealLedger's writer API and a real audit
ledger. No model is called here.
"""

from __future__ import annotations

import hashlib
import json
import sys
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
    SweptLink,
    TrialBuilder,
    shadow_store,
    tagged,
)
from _triage_observer_fixtures import POLICY
from df_pytest_child_env import workspace_child_env

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.link_heal_ledger import LEDGER_FILENAME
from fused_memory.maintenance.triage_audit import (
    CONTROL_SAMPLER_VERSION,
    AuditExpectations,
    AuditRefusal,
    ControlSampler,
    MemberRole,
    audit_snapshot,
    collect_membership,
    render_separations,
)
from fused_memory.maintenance.triage_audit_ledger import AuditKey, AuditLedger, ledger_path
from fused_memory.maintenance.triage_audit_render import RendererCommand
from fused_memory.maintenance.triage_readers import (
    QUESTIONS_DIGEST,
    Binary,
    HarmReading,
    MembershipReading,
    Question,
    QuoteField,
    QuoteRef,
    ReaderId,
    ReaderOutcome,
    normalized,
)
from fused_memory.maintenance.triage_sweep_evidence import AdjudicatorFingerprint, SweepRating
from fused_memory.services.triage_observation import ObservedAction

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


def rank(epoch_id: str, write_key: str, lifetime: int = 0) -> str:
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


#: A fast stand-in for the δ2 command: the same reply shape and witness, every content shown.
FAKE_RENDERER_SOURCE = r"""
import json, sys
document = json.load(sys.stdin)
shown = []
for section in document['sections']:
    for entry in json.loads(section['reply'])['results']:
        shown.append(entry.get('content') or '')
        shown.extend(note.get('content') or '' for note in entry.get('related_notes') or ())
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
        store, link_heal_path or ledger.path, audit or own_audit, epoch=epoch,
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

        eligible = sorted(['r-a', 'r-b', 'r-c'], key=lambda k: rank(epoch.epoch_id, k))
        assert keys(membership.controls) == eligible[:2]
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

        snapshot = await audit_snapshot(
            store, ledger.path, audit, epoch=epoch, expected=expectations(), now=NOW, renders=None,
        )

        assert snapshot.refusals == frozenset({AuditRefusal.RENDERINGS_ABSENT})
        assert snapshot.decisive is False

    @pytest.mark.asyncio
    async def test_unreadable_ledgers_and_stores_refuse_with_their_own_reason(self, world, tmp_path: Path):
        store, epoch = await _populated(world)
        _, _, _, ledger, audit = world

        missing = await snapshot_of(world, link_heal_path=tmp_path / 'absent' / LEDGER_FILENAME)
        assert AuditRefusal.LEDGER_UNAVAILABLE in missing.refusals
        assert missing.decisive is False

        broken = AuditLedger(ledger_path(tmp_path / 'other'), config=TriageAuditConfig())
        broken.close()
        unreadable = await snapshot_of(world, audit=broken)
        assert AuditRefusal.AUDIT_LEDGER_UNAVAILABLE in unreadable.refusals

        membership = await collect_membership(store, epoch, sampler=SAMPLER)
        renders = await render_separations(membership, siblings=NoSiblings(), renderer=FAKE_RENDERER)
        await store.close()
        closed = await audit_snapshot(
            store, ledger.path, audit, epoch=epoch, expected=expectations(), now=NOW, renders=renders,
        )
        assert AuditRefusal.STORE_UNAVAILABLE in closed.refusals
        assert closed.decisive is False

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
            store, ledger.path, audit, epoch=epoch, expected=expectations(), now=NOW, renders=renders,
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
