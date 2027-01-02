"""The INV-3 dead-base ledger and its killer provenance (task 8523).

``DeadBaseLedger`` is the bounded record of merge commits that will never
reach main; each entry remembers which lane event first recorded it dead
(``DeadBaseKiller``), so a ``verdict_voided`` row can name what killed the
base it voided on.
"""
from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from shared.runs_read.merge_lane import VerdictVoidRow, merge_verify_activity_in_window
from shared.runs_read.query import Read, read_runs_db

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_lane.dead_base_ledger import (
    DeadBaseKiller,
    DeadBaseLedger,
    DeadBaseSite,
    VerdictVoided,
    VoidPoint,
)
from orchestrator.merge_lane.pipeline_items import RemergeBase
from orchestrator.merge_verify_facts import RemergeReason

_HEAD = DeadBaseKiller(DeadBaseSite.HEAD_FAILED, '7')
_GATE = DeadBaseKiller(DeadBaseSite.GATE_REBASED, '42')


class TestBoundedFifo:
    def test_past_the_cap_the_oldest_is_evicted(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        for sha in ('c0', 'c1', 'c2', 'c3'):
            ledger.record(sha, _HEAD)

        assert 'c0' not in ledger
        assert all(sha in ledger for sha in ('c1', 'c2', 'c3'))
        assert len(ledger) == 3

    def test_blank_shas_are_no_ops(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record('', _HEAD)
        ledger.record('   \n', _HEAD)
        assert len(ledger) == 0

    def test_a_rerecord_keeps_the_first_killer_and_position(self) -> None:
        ledger = DeadBaseLedger(cap=2)
        ledger.record('c0', _HEAD)
        ledger.record('c1', _HEAD)
        ledger.record('c0', _GATE)
        ledger.record('c2', _HEAD)

        assert ledger.killer_of('c1') == _HEAD
        assert 'c0' not in ledger, 'a re-record must not refresh FIFO position'
        ledger.record('c3', _GATE)
        ledger.record('c3', _HEAD)
        assert ledger.killer_of('c3') == _GATE

    def test_iteration_is_oldest_first(self) -> None:
        ledger = DeadBaseLedger(cap=5)
        for sha in ('c2', 'c0', 'c1'):
            ledger.record(sha, _HEAD)
        assert list(ledger) == ['c2', 'c0', 'c1']

    def test_a_cap_below_one_is_refused(self) -> None:
        with pytest.raises(ValueError, match='cap'):
            DeadBaseLedger(cap=0)


class TestLookup:
    def test_killer_of_returns_the_recorded_killer(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record('c0', _GATE)
        assert ledger.killer_of('c0') == _GATE

    def test_killer_of_an_unknown_or_evicted_sha_is_none(self) -> None:
        ledger = DeadBaseLedger(cap=1)
        ledger.record('c0', _GATE)
        ledger.record('c1', _GATE)
        assert ledger.killer_of('c0') is None
        assert ledger.killer_of('never') is None

    def test_membership_and_record_strip_whitespace(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record(' c0\n', _HEAD)
        assert 'c0' in ledger
        assert ' c0 ' in ledger
        assert ledger.killer_of('c0\n') == _HEAD

    def test_an_empty_ledger_is_falsy(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        assert not ledger
        ledger.record('c0', _HEAD)
        assert ledger


class TestReleaseLandedModuloDocs:
    """Task 6661: a commit whose content landed through a docs-only rebase is released, and stays known as released."""

    def test_a_released_commit_leaves_the_dead_set_but_keeps_its_provenance(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record('c0', _GATE)
        ledger.record('c1', _HEAD)

        ledger.release_landed_modulo_docs('c0')

        assert 'c0' not in ledger
        assert list(ledger) == ['c1']
        assert len(ledger) == 1
        assert ledger.landed_modulo_docs('c0')
        assert ledger.killer_of('c0') == _GATE

    def test_several_commits_are_released_at_once(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        for sha in ('c0', 'c1', 'c2'):
            ledger.record(sha, _GATE)

        ledger.release_landed_modulo_docs('c0', 'c2')

        assert list(ledger) == ['c1']
        assert [sha for sha in ('c0', 'c1', 'c2') if ledger.landed_modulo_docs(sha)] == ['c0', 'c2']

    @pytest.mark.parametrize('sha', ['', '   \n', 'never'])
    def test_a_blank_or_unknown_sha_is_a_no_op(self, sha: str) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record('c0', _GATE)

        ledger.release_landed_modulo_docs(sha)

        assert list(ledger) == ['c0']
        assert not ledger.landed_modulo_docs(sha)

    def test_a_padded_sha_is_stripped_like_record(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record('c0', _GATE)

        ledger.release_landed_modulo_docs(' c0\n')

        assert 'c0' not in ledger
        assert ledger.landed_modulo_docs('c0 ')

    def test_a_dead_commit_never_released_is_not_landed(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record('c0', _GATE)

        assert not ledger.landed_modulo_docs('c0')

    def test_a_later_record_makes_it_dead_again_with_the_new_killer(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record('c0', _GATE)
        ledger.release_landed_modulo_docs('c0')

        ledger.record('c0', _HEAD)

        assert 'c0' in ledger
        assert not ledger.landed_modulo_docs('c0')
        assert ledger.killer_of('c0') == _HEAD

    def test_past_the_cap_the_oldest_release_is_evicted(self) -> None:
        ledger = DeadBaseLedger(cap=2)
        for sha in ('c0', 'c1', 'c2'):
            ledger.record(sha, _GATE)
            ledger.release_landed_modulo_docs(sha)

        assert [sha for sha in ('c0', 'c1', 'c2') if ledger.landed_modulo_docs(sha)] == ['c1', 'c2']
        assert ledger.killer_of('c0') is None


class TestKillerWire:
    def test_to_wire_is_plain_strings(self) -> None:
        wire = DeadBaseKiller(DeadBaseSite.GATE_REBASED, '42').to_wire()
        assert wire == {'site': 'gate_rebased', 'task_id': '42', 'chain_id': None}
        assert type(wire['site']) is str and type(wire['task_id']) is str

    def test_site_vocabulary_is_closed(self) -> None:
        assert {site.value for site in DeadBaseSite} == {
            'head_failed', 'cascade_remerge', 'adoption_void', 'runner_unavailable',
            'gate_rebased', 'gate_reanchor', 'gate_unlanded', 'dispatch_void',
            'stale_discard', 'chain_released', 'requeued', 'abandoned',
        }


class TestKillerChainId:
    """A chain_released killer names the round whose hold ended (plans/merge-chain-visibility-prd.md §8.1)."""

    def test_a_killer_outside_a_round_writes_a_null_chain_id(self) -> None:
        assert DeadBaseKiller(DeadBaseSite.HEAD_FAILED, '7').to_wire() == {
            'site': 'head_failed', 'task_id': '7', 'chain_id': None,
        }

    def test_a_chain_released_killer_writes_its_round(self) -> None:
        killer = DeadBaseKiller(DeadBaseSite.CHAIN_RELEASED, 't', chain_id='ch-1')
        assert killer.to_wire()['chain_id'] == 'ch-1'

    def test_the_ledger_keeps_the_first_killers_chain_id(self) -> None:
        ledger = DeadBaseLedger(cap=3)
        ledger.record('c0', DeadBaseKiller(DeadBaseSite.CHAIN_RELEASED, 't', chain_id='ch-1'))
        ledger.record('c0', DeadBaseKiller(DeadBaseSite.CHAIN_RELEASED, 't', chain_id='ch-2'))
        killer = ledger.killer_of('c0')
        assert killer is not None and killer.chain_id == 'ch-1'


class TestVerdictVoided:
    """A verdict_voided row names its round and its killer's round (plans/merge-chain-visibility-prd.md §8.1, H10 and H11)."""

    _EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

    def _written(self, tmp_path: Path, voided: VerdictVoided) -> tuple[VerdictVoidRow, dict[str, Any]]:
        """*voided* written to a real store: the dashboard reader's row, and the stored data."""
        events = EventStore(tmp_path / 'events.db', 'run-1')
        events.emit(EventType.verdict_voided, task_id='S', phase='merge', data=voided.to_event_data())
        result = read_runs_db(events.db_path, merge_verify_activity_in_window(since=self._EPOCH, per_type=5))
        assert isinstance(result, Read), result
        (void,) = result.value.voids
        (stored,) = events.fetch_events_since(EventType.verdict_voided, self._EPOCH, fire_safe=False)
        return void, stored['data']

    def test_a_void_in_a_round_names_its_round_and_the_round_that_killed_its_base(self, tmp_path: Path) -> None:
        void, data = self._written(tmp_path, VerdictVoided(
            dead_link='d' * 40,
            point=VoidPoint.ADOPTION,
            item_commit='c' * 40,
            killer=DeadBaseKiller(DeadBaseSite.CHAIN_RELEASED, 't', chain_id='ch-0'),
            chain_id='ch-1',
            anchor=RemergeBase('a' * 40, RemergeReason.LIVE_TIP),
        ))

        assert (void.task_id, void.chain_id, void.killer_site, void.item_commit) == (
            'S', 'ch-1', 'chain_released', 'c' * 40,
        )
        assert data == {
            'dead_link': 'd' * 40,
            'reason': 'chain_dead',
            'point': 'adoption',
            'item_commit': 'c' * 40,
            'killer': {'site': 'chain_released', 'task_id': 't', 'chain_id': 'ch-0'},
            'chain_id': 'ch-1',
            'anchor_reason': 'live_tip',
            'anchor_base': 'a' * 40,
        }

    def test_a_void_outside_a_round_with_an_unknown_killer_writes_nulls(self, tmp_path: Path) -> None:
        void, data = self._written(tmp_path, VerdictVoided(
            dead_link='d' * 40,
            point=VoidPoint.DISPATCH,
            item_commit=None,
            killer=None,
            chain_id=None,
            anchor=RemergeBase('a' * 40, RemergeReason.LIVE_TIP),
        ))

        assert (void.chain_id, void.killer_site) == (None, None)
        assert {'killer', 'chain_id'} <= data.keys()
        assert (data['killer'], data['chain_id']) == (None, None)
