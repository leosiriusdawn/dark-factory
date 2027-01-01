"""scripts/check_chain_round_records.py: the β audit of plans/merge-chain-visibility-prd.md §10.

The script reads a runs.db's round records, merge verifies and merge
finalizations through EventStore and reports shared.merge_chain's audit.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import check_chain_round_records
import pytest
from orchestrator.event_store import EventStore, EventType
from shared.merge_chain import (
    ChainFinal,
    ChainMember,
    ChainOutcome,
    ChainRoundSettled,
    ChainRoundStarted,
    MemberFinal,
    MemberKind,
)

_REFUSAL = 'deep verifies but no round records: β not deployed or not recording'
_NOTE = 'no deep verifies in window: batching off or every batch of one'
_OWNER = ChainMember('r-0', 't-0', MemberKind.NEW)
_MEMBERS = (_OWNER, ChainMember('r-1', 't-1', MemberKind.NEW))


def _started(chain_id: str) -> dict[str, Any]:
    return ChainRoundStarted(chain_id, _OWNER, _MEMBERS, 10.0, 20.0).to_event_data()


def _settled(chain_id: str) -> dict[str, Any]:
    return ChainRoundSettled(
        chain_id=chain_id,
        outcome=ChainOutcome.TIP_RED,
        built=2,
        truncated_reason=None,
        landed=0,
        stop=None,
        cancel_cause=None,
        fault=None,
        no_evidence=None,
        observation_id='obs-1',
        vouched_by=None,
        finals=tuple(ChainFinal(m.request_id, MemberFinal.RESTORED) for m in _MEMBERS),
    ).to_event_data()


def _store(tmp_path: Path) -> tuple[Path, EventStore]:
    db = tmp_path / 'runs.db'
    return db, EventStore(db, run_id='run-1')


def _emit(store: EventStore, event_type: EventType, data: dict[str, Any]) -> None:
    store.emit(event_type, task_id='t-0', phase='merge', data=data)


def _round(store: EventStore, chain_id: str, *, settles: int = 1) -> None:
    _emit(store, EventType.merge_chain_round_started, _started(chain_id))
    _emit(store, EventType.merge_verify, {'chain_items': 2, 'chain_id': chain_id, 'passed': False})
    for _ in range(settles):
        _emit(store, EventType.merge_chain_round_settled, _settled(chain_id))


def _run(db: Path, capsys: pytest.CaptureFixture[str], *extra: str) -> tuple[int, str]:
    code = check_chain_round_records.main(['--runs-db', str(db), *extra])
    captured = capsys.readouterr()
    return code, captured.out + captured.err


def test_a_missing_runs_db_is_refused_without_creating_it(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db = tmp_path / 'absent' / 'runs.db'
    code, output = _run(db, capsys)
    assert code != 0
    assert str(db) in output
    assert not db.exists()
    assert not db.parent.exists()


def test_a_clean_round_passes(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db, store = _store(tmp_path)
    _round(store, 'ch-1')
    code, output = _run(db, capsys)
    assert code == 0, output
    assert 'rounds started: 1' in output
    assert 'rounds settled: 1' in output
    assert 'rejected records: 0' in output
    assert 'violations: none' in output


def test_a_double_settle_fails(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db, store = _store(tmp_path)
    _round(store, 'ch-1', settles=2)
    code, output = _run(db, capsys)
    assert code != 0
    assert 'double_settle' in output
    assert 'ch-1' in output


def test_deep_verifies_without_round_records_are_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db, store = _store(tmp_path)
    _emit(store, EventType.merge_verify, {'chain_items': 3, 'chain_id': None, 'passed': True})
    code, output = _run(db, capsys)
    assert code != 0
    assert _REFUSAL in output


def test_no_deep_verifies_is_a_note_not_a_failure(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db, store = _store(tmp_path)
    _emit(store, EventType.merge_verify, {'chain_items': 1, 'chain_id': None, 'passed': True})
    code, output = _run(db, capsys)
    assert code == 0, output
    assert _NOTE in output


def test_since_leaves_out_older_rows(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db, store = _store(tmp_path)
    _round(store, 'ch-old', settles=2)
    _round(store, 'ch-new')
    starts = store.fetch_events_after([EventType.merge_chain_round_started], 0, 10)
    (since,) = (row['timestamp'] for row in starts if row['data']['chain_id'] == 'ch-new')
    assert _run(db, capsys)[0] != 0
    code, output = _run(db, capsys, '--since', since)
    assert code == 0, output
    assert 'ch-old' not in output
