"""TriageStore over real SQLite files: opening, epoch authority, trial joins, retention and erasure.

Every assertion reads through the store's public methods or the real files on
disk. A restart is a second TriageStore opened over the same file while the
first is still open, so nothing a graceful close would flush is relied on.
"""

import os
import sqlite3
import stat
from collections.abc import AsyncIterator
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import pytest
import pytest_asyncio

from fused_memory.services.triage_evidence import TriageLimits
from fused_memory.services.triage_store import (
    REQUIRED_TABLES,
    SCHEMA_VERSION,
    STORE_FILENAME,
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)

pytestmark = pytest.mark.medium

REPLAY_WINDOW = timedelta(hours=1)


def _store(data_dir: Path, **kwargs) -> TriageStore:
    kwargs.setdefault('replay_window', REPLAY_WINDOW)
    kwargs.setdefault('limits', TriageLimits(pending_capacity=4))
    return TriageStore.in_data_dir(data_dir, **kwargs)


@pytest_asyncio.fixture
async def store(tmp_path: Path) -> AsyncIterator[TriageStore]:
    opened = _store(tmp_path)
    await opened.open()
    try:
        yield opened
    finally:
        await opened.close()


def _private_file(path: Path, content: bytes = b'') -> Path:
    """Create *path* owner-only, as the store itself would, so only its content is under test."""
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        os.write(fd, content)
    finally:
        os.close(fd)
    return path


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


async def _refused(store: TriageStore) -> TriageStoreUnavailable:
    with pytest.raises(TriageStoreUnavailable) as caught:
        await store.open()
    await store.close()
    return caught.value


class TestOpeningAndAvailability:
    @pytest.mark.asyncio
    async def test_a_fresh_open_creates_an_owner_only_file(self, store: TriageStore, tmp_path: Path):
        path = tmp_path / STORE_FILENAME

        assert path.is_file()
        assert _mode(path) == 0o600
        assert path.stat().st_uid == os.geteuid()

    @pytest.mark.asyncio
    async def test_a_group_readable_file_is_refused_and_left_alone(self, tmp_path: Path):
        first = _store(tmp_path)
        await first.open()
        await first.close()
        path = tmp_path / STORE_FILENAME
        path.chmod(0o644)

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.PERMISSIONS
        assert _mode(path) == 0o644

    @pytest.mark.asyncio
    async def test_a_newer_schema_is_refused(self, tmp_path: Path):
        path = _private_file(tmp_path / STORE_FILENAME)
        with closing(sqlite3.connect(path)) as raw:
            raw.execute(f'PRAGMA user_version = {SCHEMA_VERSION + 1}')
            raw.commit()

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.SCHEMA_MISMATCH

    @pytest.mark.asyncio
    async def test_a_foreign_unversioned_database_is_refused(self, tmp_path: Path):
        path = _private_file(tmp_path / STORE_FILENAME)
        with closing(sqlite3.connect(path)) as raw:
            raw.execute('CREATE TABLE something_else (x INTEGER)')
            raw.commit()

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.SCHEMA_MISMATCH

    @pytest.mark.asyncio
    async def test_a_current_version_missing_a_table_is_refused(self, tmp_path: Path):
        first = _store(tmp_path)
        await first.open()
        await first.close()
        assert 'trial_pairs' in REQUIRED_TABLES
        with closing(sqlite3.connect(tmp_path / STORE_FILENAME)) as raw:
            raw.execute('DROP TABLE trial_pairs')
            raw.commit()

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.SCHEMA_MISMATCH

    @pytest.mark.asyncio
    async def test_a_file_that_is_not_a_database_is_a_storage_fault(self, tmp_path: Path):
        _private_file(tmp_path / STORE_FILENAME, b'this is not a sqlite database. ' * 200)

        refusal = await _refused(_store(tmp_path))

        assert refusal.reason is UnavailableReason.STORAGE

    @pytest.mark.asyncio
    async def test_a_file_it_created_reopens_empty(self, tmp_path: Path):
        first = _store(tmp_path)
        await first.open()
        await first.close()

        again = _store(tmp_path)
        await again.open()
        try:
            assert await again.current_epoch() is None
        finally:
            await again.close()

    @pytest.mark.asyncio
    async def test_a_store_that_is_not_open_refuses_reads(self, tmp_path: Path):
        never = _store(tmp_path)
        with pytest.raises(TriageStoreUnavailable) as before_open:
            await never.current_epoch()
        assert before_open.value.reason is UnavailableReason.CLOSED

        opened = _store(tmp_path)
        await opened.open()
        await opened.close()
        await opened.close()
        with pytest.raises(TriageStoreUnavailable) as after_close:
            await opened.current_epoch()
        assert after_close.value.reason is UnavailableReason.CLOSED

    @pytest.mark.asyncio
    async def test_a_spent_deadline_is_a_timeout_and_leaves_the_path_usable(self, tmp_path: Path):
        refusal = await _refused(_store(tmp_path, op_deadline_s=0))

        assert refusal.reason is UnavailableReason.TIMEOUT
        later = _store(tmp_path)
        await later.open()
        try:
            assert await later.current_epoch() is None
        finally:
            await later.close()

    @pytest.mark.asyncio
    async def test_every_refusal_names_its_reason_and_operation(self, tmp_path: Path):
        never = _store(tmp_path)
        with pytest.raises(TriageStoreUnavailable) as closed:
            await never.current_epoch()
        _private_file(tmp_path / STORE_FILENAME, b'garbage ' * 600)
        storage = await _refused(_store(tmp_path))

        for refusal in (closed.value, storage):
            assert refusal.reason.value in str(refusal)
            assert refusal.operation in str(refusal)
        assert closed.value.operation == 'current_epoch'
        assert storage.operation == 'open'
