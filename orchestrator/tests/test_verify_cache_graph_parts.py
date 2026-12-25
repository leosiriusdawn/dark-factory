"""The verify cache's on-disk store of per-file source models, keyed by rule version, interpreter and blob (task 13307)."""

from __future__ import annotations

import sqlite3
import subprocess
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _orch_helpers import git_env_with_ceiling
from _verify_cache_source_fixtures import dedent_source, git_blob_id
from shared.project_layout import CheckoutRootError

from orchestrator.verify_cache.graph_parts import (
    PART_RETENTION,
    MemoizedParts,
    PartStore,
    graph_parts_db_path,
    parts_store_for,
)
from orchestrator.verify_cache.source_model import RULE_VERSION, SourceModel, model

_T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

_SOURCE_A = dedent_source('import os\n\ndef f(x):\n    return getattr(os, x)\n')
_SOURCE_B = dedent_source('class C:\n    field: int = 0\n')


def _part(source: bytes) -> tuple[str, SourceModel]:
    return git_blob_id(source), model(source)


class TestPartStore:
    def test_save_then_load_returns_only_saved_parts(self, tmp_path: Path) -> None:
        store = PartStore(tmp_path / 'parts.db')
        oid, part = _part(_SOURCE_A)
        store.save({oid: part}, _T0)
        assert store.load([oid, git_blob_id(_SOURCE_B)], _T0) == {oid: part}

    def test_a_missing_db_is_a_cold_start_that_creates_nothing(self, tmp_path: Path) -> None:
        db = tmp_path / 'data' / 'parts.db'
        assert PartStore(db).load([git_blob_id(_SOURCE_A)], _T0) == {}
        assert not db.parent.exists()

    def test_save_creates_the_db_and_its_parent(self, tmp_path: Path) -> None:
        db = tmp_path / 'data' / 'orchestrator' / 'parts.db'
        PartStore(db).save(dict([_part(_SOURCE_A)]), _T0)
        assert db.is_file()

    def test_an_unparsed_model_round_trips(self, tmp_path: Path) -> None:
        store = PartStore(tmp_path / 'parts.db')
        oid, part = _part(b'def f(:\n')
        store.save({oid: part}, _T0)
        assert store.load([oid], _T0) == {oid: part}

    @pytest.mark.parametrize(
        'other',
        [lambda db: PartStore(db, rule_version=RULE_VERSION + 1), lambda db: PartStore(db, interpreter='9.99')],
        ids=['rule-version', 'interpreter'],
    )
    def test_generations_are_isolated(self, tmp_path: Path, other: Callable[[Path], PartStore]) -> None:
        db = tmp_path / 'parts.db'
        oid, part = _part(_SOURCE_A)
        PartStore(db).save({oid: part}, _T0)
        assert other(db).load([oid], _T0) == {}
        assert PartStore(db).load([oid], _T0) == {oid: part}

    def test_prune_drops_other_generations_at_once(self, tmp_path: Path) -> None:
        db = tmp_path / 'parts.db'
        oid, part = _part(_SOURCE_A)
        PartStore(db).save({oid: part}, _T0)
        PartStore(db, rule_version=RULE_VERSION + 1).save({oid: part}, _T0)
        PartStore(db, interpreter='9.99').save({oid: part}, _T0)
        assert PartStore(db).prune(_T0) == 2
        assert PartStore(db, rule_version=RULE_VERSION + 1).load([oid], _T0) == {}
        assert PartStore(db).load([oid], _T0) == {oid: part}

    def test_prune_drops_parts_unused_past_the_retention(self, tmp_path: Path) -> None:
        store = PartStore(tmp_path / 'parts.db')
        kept_oid, kept = _part(_SOURCE_A)
        stale_oid, stale = _part(_SOURCE_B)
        store.save({kept_oid: kept, stale_oid: stale}, _T0)
        store.load([kept_oid], _T0 + PART_RETENTION - timedelta(days=1))
        assert store.prune(_T0 + PART_RETENTION + timedelta(days=1)) == 1
        assert store.load([kept_oid, stale_oid], _T0 + PART_RETENTION + timedelta(days=1)) == {kept_oid: kept}

    def test_prune_keeps_parts_used_within_the_retention(self, tmp_path: Path) -> None:
        store = PartStore(tmp_path / 'parts.db')
        store.save(dict([_part(_SOURCE_A)]), _T0)
        assert store.prune(_T0 + PART_RETENTION - timedelta(seconds=1)) == 0

    def test_prune_of_a_missing_db_deletes_nothing(self, tmp_path: Path) -> None:
        assert PartStore(tmp_path / 'absent.db').prune(_T0) == 0
        assert not (tmp_path / 'absent.db').exists()

    def test_an_undecodable_part_is_not_returned_and_is_dropped(self, tmp_path: Path) -> None:
        db = tmp_path / 'parts.db'
        store = PartStore(db)
        oid, part = _part(_SOURCE_A)
        store.save({oid: part}, _T0)
        with sqlite3.connect(db) as conn:
            conn.execute('UPDATE parts SET model = ?', (b'not a compressed model',))
        conn.close()
        assert store.load([oid], _T0) == {}
        with sqlite3.connect(db) as conn:
            remaining = conn.execute('SELECT COUNT(*) FROM parts').fetchone()[0]
        conn.close()
        assert remaining == 0

    def test_many_oids_load_in_batches(self, tmp_path: Path) -> None:
        store = PartStore(tmp_path / 'parts.db')
        sources = [f'X = {i}\n'.encode() for i in range(2500)]
        parts = dict(_part(source) for source in sources)
        store.save(parts, _T0)
        assert store.load(list(parts), _T0) == parts


class TestDbPath:
    def test_the_db_lives_in_the_main_checkouts_orchestrator_data(self, tmp_path: Path) -> None:
        assert graph_parts_db_path(tmp_path) == tmp_path / 'data' / 'orchestrator' / 'verify_cache_graph.db'


@pytest.mark.medium
class TestStoreForACheckout:
    def test_a_linked_worktree_uses_the_main_checkouts_db(self, tmp_path: Path) -> None:
        main = seed_repo(tmp_path / 'main', RepoSeed(files=(('a.py', 'X = 1\n'),), message='seed'))
        worktree = tmp_path / 'linked'
        subprocess.run(
            ['git', 'worktree', 'add', '--detach', str(worktree)],
            cwd=main,
            env=git_env_with_ceiling(main),
            check=True,
            capture_output=True,
        )
        assert parts_store_for(worktree).db_path.resolve() == graph_parts_db_path(main).resolve()
        assert parts_store_for(main).db_path.resolve() == graph_parts_db_path(main).resolve()

    def test_a_directory_in_no_checkout_raises(self, tmp_path: Path) -> None:
        with pytest.raises(CheckoutRootError):
            parts_store_for(tmp_path)



_SOURCE_C = dedent_source('def g():\n    return 1\n')


class _CountingBacking:
    """A part cache over a real PartStore that records the oids each load asks for, and each save and prune."""

    def __init__(self, db_path: Path) -> None:
        self.store = PartStore(db_path)
        self.asked: list[list[str]] = []
        self.saved: list[list[str]] = []
        self.pruned: list[datetime] = []

    def load(self, oids: Sequence[str], now: datetime) -> dict[str, SourceModel]:
        self.asked.append(sorted(oids))
        return self.store.load(oids, now)

    def save(self, models: Mapping[str, SourceModel], now: datetime) -> None:
        self.saved.append(sorted(models))
        self.store.save(models, now)

    def prune(self, now: datetime) -> int:
        self.pruned.append(now)
        return self.store.prune(now)


class TestMemoizedParts:
    def test_a_second_load_asks_the_backing_store_only_for_unseen_oids(self, tmp_path: Path) -> None:
        backing = _CountingBacking(tmp_path / 'parts.db')
        a, b, c = _part(_SOURCE_A), _part(_SOURCE_B), _part(_SOURCE_C)
        backing.store.save(dict([a, b, c]), _T0)
        memo = MemoizedParts(backing)
        assert memo.load([a[0], b[0]], _T0) == dict([a, b])
        assert memo.load([b[0], c[0], a[0]], _T0) == dict([a, b, c])
        assert backing.asked == [sorted([a[0], b[0]]), [c[0]]]

    def test_a_load_of_only_seen_oids_asks_the_backing_store_nothing(self, tmp_path: Path) -> None:
        backing = _CountingBacking(tmp_path / 'parts.db')
        a = _part(_SOURCE_A)
        backing.store.save(dict([a]), _T0)
        memo = MemoizedParts(backing)
        memo.load([a[0]], _T0)
        assert memo.load([a[0]], _T0) == dict([a])
        assert backing.asked == [[a[0]]]

    def test_an_oid_the_backing_store_lacks_is_asked_again(self, tmp_path: Path) -> None:
        backing = _CountingBacking(tmp_path / 'parts.db')
        memo = MemoizedParts(backing)
        oid = git_blob_id(_SOURCE_A)
        assert memo.load([oid], _T0) == {}
        assert memo.load([oid], _T0) == {}
        assert backing.asked == [[oid], [oid]]

    def test_saved_parts_are_served_without_asking_and_the_save_delegates(self, tmp_path: Path) -> None:
        backing = _CountingBacking(tmp_path / 'parts.db')
        memo = MemoizedParts(backing)
        a = _part(_SOURCE_A)
        memo.save(dict([a]), _T0)
        assert backing.saved == [[a[0]]]
        assert backing.store.load([a[0]], _T0) == dict([a])
        assert memo.load([a[0]], _T0) == dict([a])
        assert backing.asked == []

    def test_prune_delegates(self, tmp_path: Path) -> None:
        backing = _CountingBacking(tmp_path / 'parts.db')
        backing.store.save(dict([_part(_SOURCE_A)]), _T0 - PART_RETENTION - timedelta(days=1))
        assert MemoizedParts(backing).prune(_T0) == 1
        assert backing.pruned == [_T0]
