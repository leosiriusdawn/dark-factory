"""``overtaken_claims.db``: what the overtaken-claim adjudicator has judged and written.

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7. The ledger
lives at ``<reconciliation.data_dir>/overtaken_claims.db`` and holds four
things:

- runs, with the backlog each left per claim kind, and whether it was a dry
  run, whose verdicts and backlog bind nothing;
- judgments, each a verdict or a typed failure, with the input seen, the
  note's hash and the adjudicator's identity;
- the last time each task was seen unfinished;
- amendment writes and their outcomes.

:class:`SweepLock` keeps two sweeps from running at once.

Imports :mod:`overtaken_claim_candidates`, the modules' shared vocabulary, and
the judge's failure labels from :mod:`link_adjudicator`.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import sqlite3
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from fused_memory.maintenance.link_adjudicator import AdjudicationFailure
from fused_memory.maintenance.overtaken_claim_candidates import (
    ClaimKey,
    ClaimKind,
    ClaimVerdict,
    PriorJudgment,
    UnlandedWrite,
)

LEDGER_FILENAME = 'overtaken_claims.db'
LOCK_FILENAME = 'overtaken_claims.lock'
_BUSY_TIMEOUT_MS = 5000


class AmendmentClaim(StrEnum):
    """What an amendment says: the claim was overtaken, or the task reopened since."""

    OVERTAKEN = 'overtaken'
    REOPENED = 'reopened'


class WriteOutcome(StrEnum):
    WRITTEN = 'written'
    ADOPTED = 'adopted'
    STALE_INPUT = 'stale_input'
    FAILED = 'failed'
    WITHHELD = 'withheld'


#: The outcomes whose amendment stands on the parent note.
LANDED_OUTCOMES: frozenset[WriteOutcome] = frozenset({WriteOutcome.WRITTEN, WriteOutcome.ADOPTED})

#: What an ``overtaken`` verdict calls for after each outcome that is not in LANDED_OUTCOMES.
_UNLANDED: Mapping[WriteOutcome, UnlandedWrite] = MappingProxyType({
    WriteOutcome.FAILED: UnlandedWrite.RETRY,
    WriteOutcome.WITHHELD: UnlandedWrite.RETRY,
    WriteOutcome.STALE_INPUT: UnlandedWrite.REJUDGE,
})

_SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    dry_run INTEGER NOT NULL,
    finished_at TEXT,
    counts_json TEXT
);
CREATE TABLE IF NOT EXISTS run_backlogs (
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    kind TEXT NOT NULL,
    backlog INTEGER NOT NULL,
    PRIMARY KEY (run_id, kind)
);
CREATE TABLE IF NOT EXISTS judgments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    project_id TEXT NOT NULL,
    note_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    seen TEXT NOT NULL,
    note_sha256 TEXT NOT NULL,
    model TEXT NOT NULL,
    prompt_sha256 TEXT NOT NULL,
    verdict TEXT,
    sentence TEXT NOT NULL,
    failure TEXT,
    failure_detail TEXT NOT NULL,
    judged_at TEXT NOT NULL,
    finished_how TEXT
);
CREATE INDEX IF NOT EXISTS judgments_by_key
    ON judgments (project_id, note_id, kind, subject);
CREATE TABLE IF NOT EXISTS task_sightings (
    ref TEXT PRIMARY KEY,
    last_unfinished_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS writes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    project_id TEXT NOT NULL,
    note_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    parent_id TEXT NOT NULL,
    claim TEXT NOT NULL,
    outcome TEXT NOT NULL,
    amendment_id TEXT,
    detail TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS writes_by_key ON writes (project_id, note_id, kind, subject);
CREATE INDEX IF NOT EXISTS writes_by_parent ON writes (project_id, parent_id);
"""

#: Columns added after a ledger file may first have been created, each with its declaration.
_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ('judgments', 'finished_how', 'TEXT'),
)

_KEY_MATCH = 'project_id = ? AND note_id = ? AND kind = ? AND subject = ?'


def _stamp(at: datetime) -> str:
    """A fixed-width UTC instant, so stored instants sort as text."""
    if at.tzinfo is None:
        raise ValueError(f'the ledger stores aware instants only; got {at.isoformat()}')
    return at.astimezone(UTC).isoformat(timespec='microseconds')


def _key_values(key: ClaimKey) -> tuple[str, str, str, str]:
    return (key.project_id, key.note_id, key.kind.value, key.subject)


@dataclass(frozen=True)
class JudgmentRecord:
    """One claim's judgment: exactly one of a verdict and a typed failure label.

    *finished_how* is set for a task link only: how the task finished, as the
    judge saw it.
    """

    key: ClaimKey
    seen: str
    note_sha256: str
    model: str
    prompt_sha256: str
    judged_at: datetime
    verdict: ClaimVerdict | None = None
    sentence: str = ''
    failure: AdjudicationFailure | None = None
    failure_detail: str = ''
    finished_how: str | None = None

    def __post_init__(self) -> None:
        if (self.verdict is None) == (self.failure is None):
            raise ValueError(
                'a judgment carries exactly one of a verdict and a failure; got '
                f'verdict={self.verdict!r} failure={self.failure!r}',
            )


def _judgment_record(row: sqlite3.Row) -> JudgmentRecord:
    return JudgmentRecord(
        key=ClaimKey(row['project_id'], row['note_id'], ClaimKind(row['kind']), row['subject']),
        seen=row['seen'],
        note_sha256=row['note_sha256'],
        model=row['model'],
        prompt_sha256=row['prompt_sha256'],
        judged_at=datetime.fromisoformat(row['judged_at']),
        verdict=None if row['verdict'] is None else ClaimVerdict(row['verdict']),
        sentence=row['sentence'],
        failure=None if row['failure'] is None else AdjudicationFailure(row['failure']),
        failure_detail=row['failure_detail'],
        finished_how=row['finished_how'],
    )


@dataclass(frozen=True)
class LedgeredVerdict:
    """A claim's newest verdict: *prior* as the due rules read it, and *judgment*, the
    whole row it was read from."""

    prior: PriorJudgment
    judgment: JudgmentRecord


@dataclass(frozen=True)
class AmendmentRow:
    claim: AmendmentClaim
    outcome: WriteOutcome
    amendment_id: str | None
    recorded_at: datetime
    detail: str = ''


class OvertakenClaimsLedger:
    """One connection, in WAL under the shared durability triad; a commit per operation."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._conn = sqlite3.connect(db_path)
        apply_full_durability_pragmas_sync(self._conn, busy_timeout_ms=_BUSY_TIMEOUT_MS)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(_SCHEMA)
        self._add_missing_columns()
        self._conn.commit()

    def _add_missing_columns(self) -> None:
        """Bring a ledger file created before a column was added up to the schema."""
        for table, column, declared in _ADDED_COLUMNS:
            present = {row['name'] for row in self._conn.execute(f'PRAGMA table_info({table})')}
            if column not in present:
                self._conn.execute(f'ALTER TABLE {table} ADD COLUMN {column} {declared}')

    def close(self) -> None:
        self._conn.close()

    def begin_run(self, *, started_at: datetime, dry_run: bool = False) -> str:
        run_id = uuid.uuid4().hex
        with self._conn:
            self._conn.execute(
                'INSERT INTO runs (run_id, started_at, dry_run) VALUES (?, ?, ?)',
                (run_id, _stamp(started_at), int(dry_run)),
            )
        return run_id

    def finish_run(
        self,
        run_id: str,
        *,
        finished_at: datetime,
        counts: Mapping[str, Any],
        backlog: Mapping[ClaimKind, int],
    ) -> None:
        with self._conn:
            self._conn.execute(
                'UPDATE runs SET finished_at = ?, counts_json = ? WHERE run_id = ?',
                (_stamp(finished_at), json.dumps(counts, sort_keys=True), run_id),
            )
            self._conn.executemany(
                'INSERT OR REPLACE INTO run_backlogs (run_id, kind, backlog) VALUES (?, ?, ?)',
                [(run_id, kind.value, count) for kind, count in backlog.items()],
            )

    def recent_backlogs(self, kind: ClaimKind, runs: int) -> list[int]:
        """The backlog *kind* had at the end of each of the newest *runs* finished runs that
        were not dry runs, newest first."""
        rows = self._conn.execute(
            'SELECT b.backlog FROM runs r JOIN run_backlogs b ON b.run_id = r.run_id '
            'WHERE r.finished_at IS NOT NULL AND r.dry_run = 0 AND b.kind = ? '
            'ORDER BY r.finished_at DESC, r.rowid DESC LIMIT ?',
            (kind.value, runs),
        )
        return [row['backlog'] for row in rows]

    def record_judgment(self, run_id: str, record: JudgmentRecord) -> None:
        with self._conn:
            self._conn.execute(
                'INSERT INTO judgments (run_id, project_id, note_id, kind, subject, seen, '
                'note_sha256, model, prompt_sha256, verdict, sentence, failure, '
                'failure_detail, judged_at, finished_how) '
                'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    run_id, *_key_values(record.key), record.seen, record.note_sha256,
                    record.model, record.prompt_sha256,
                    None if record.verdict is None else record.verdict.value,
                    record.sentence,
                    None if record.failure is None else record.failure.value,
                    record.failure_detail, _stamp(record.judged_at), record.finished_how,
                ),
            )

    def run_judgments(self, run_id: str) -> tuple[JudgmentRecord, ...]:
        """Every judgment *run_id* recorded, in the order it recorded them."""
        rows = self._conn.execute('SELECT * FROM judgments WHERE run_id = ? ORDER BY id', (run_id,))
        return tuple(_judgment_record(row) for row in rows)

    def latest_verdict(self, key: ClaimKey) -> LedgeredVerdict | None:
        """The newest verdict for *key*; neither a failed judgment nor a dry run's verdict is one.

        For an ``overtaken`` verdict its prior also says what became of its
        amendment writes, the ``overtaken`` rows recorded at or after the
        verdict: a run stamps its judgments and its writes with the same instant.
        """
        row = self._conn.execute(
            f'SELECT * FROM judgments WHERE {_KEY_MATCH} '
            'AND verdict IS NOT NULL '
            'AND run_id NOT IN (SELECT run_id FROM runs WHERE dry_run = 1) '
            'ORDER BY judged_at DESC, id DESC LIMIT 1',
            _key_values(key),
        ).fetchone()
        judgment = None if row is None else _judgment_record(row)
        if judgment is None or judgment.verdict is None:
            return None
        prior = PriorJudgment(verdict=judgment.verdict, seen=judgment.seen, judged_at=judgment.judged_at)
        if judgment.verdict is ClaimVerdict.OVERTAKEN:
            prior = self._with_unlanded_write(key, prior)
        return LedgeredVerdict(prior=prior, judgment=judgment)

    def _with_unlanded_write(self, key: ClaimKey, prior: PriorJudgment) -> PriorJudgment:
        """*prior*, saying what it calls for if its amendment was tried and did not land."""
        outcomes = [
            row.outcome for row in self.write_rows(key)
            if row.claim is AmendmentClaim.OVERTAKEN and row.recorded_at >= prior.judged_at
        ]
        if not outcomes or any(outcome in LANDED_OUTCOMES for outcome in outcomes):
            return prior
        return replace(
            prior,
            unlanded=_UNLANDED[outcomes[-1]],
            failed_writes=outcomes.count(WriteOutcome.FAILED),
        )

    def record_unfinished(self, ref: str, at: datetime) -> None:
        with self._conn:
            self._conn.execute(
                'INSERT INTO task_sightings (ref, last_unfinished_at) VALUES (?, ?) '
                'ON CONFLICT(ref) DO UPDATE SET last_unfinished_at = '
                'MAX(last_unfinished_at, excluded.last_unfinished_at)',
                (ref, _stamp(at)),
            )

    def last_unfinished_at(self, ref: str) -> datetime | None:
        row = self._conn.execute(
            'SELECT last_unfinished_at FROM task_sightings WHERE ref = ?', (ref,),
        ).fetchone()
        return None if row is None else datetime.fromisoformat(row['last_unfinished_at'])

    def record_write(
        self,
        run_id: str,
        key: ClaimKey,
        claim: AmendmentClaim,
        outcome: WriteOutcome,
        *,
        parent_id: str,
        amendment_id: str | None,
        at: datetime,
        detail: str = '',
    ) -> None:
        with self._conn:
            self._conn.execute(
                'INSERT INTO writes (run_id, project_id, note_id, kind, subject, parent_id, '
                'claim, outcome, amendment_id, detail, recorded_at) '
                'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    run_id, *_key_values(key), parent_id, claim.value, outcome.value,
                    amendment_id, detail, _stamp(at),
                ),
            )

    def write_rows(self, key: ClaimKey) -> tuple[AmendmentRow, ...]:
        """Every write attempt for *key*, whatever its outcome, oldest first."""
        rows = self._conn.execute(
            'SELECT claim, outcome, amendment_id, recorded_at, detail FROM writes '
            f'WHERE {_KEY_MATCH} ORDER BY recorded_at, id',
            _key_values(key),
        )
        return tuple(
            AmendmentRow(
                claim=AmendmentClaim(row['claim']),
                outcome=WriteOutcome(row['outcome']),
                amendment_id=row['amendment_id'],
                recorded_at=datetime.fromisoformat(row['recorded_at']),
                detail=row['detail'],
            )
            for row in rows
        )

    def amendment_history(self, key: ClaimKey) -> tuple[AmendmentRow, ...]:
        """The amendments standing for *key* (written or adopted), oldest first."""
        return tuple(row for row in self.write_rows(key) if row.outcome in LANDED_OUTCOMES)

    def ledgered_amendment_ids(self, project_id: str, parent_id: str) -> frozenset[str]:
        rows = self._conn.execute(
            'SELECT amendment_id FROM writes WHERE project_id = ? AND parent_id = ? '
            'AND amendment_id IS NOT NULL',
            (project_id, parent_id),
        )
        return frozenset(row['amendment_id'] for row in rows)


@dataclass(frozen=True)
class LockHolder:
    pid: int
    started_at: str


class SweepLockHeld(RuntimeError):
    """Another overtaken-claims sweep holds the lock."""

    def __init__(self, lock_path: Path, holder: LockHolder | None) -> None:
        self.lock_path = lock_path
        self.holder = holder
        named = f'pid {holder.pid} since {holder.started_at}' if holder else 'an unrecorded holder'
        super().__init__(f'overtaken-claims sweep lock {lock_path} is held by {named}')


class SweepLock:
    """An exclusive lock on one ledger directory's sweeps, released by the kernel on a crash."""

    def __init__(self, ledger_dir: Path) -> None:
        self.lock_path = ledger_dir / LOCK_FILENAME
        self._fd: int | None = None

    def __enter__(self) -> SweepLock:
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            holder = _read_holder(fd)
            os.close(fd)
            raise SweepLockHeld(self.lock_path, holder) from None
        _write_holder(fd, LockHolder(pid=os.getpid(), started_at=_stamp(datetime.now(UTC))))
        self._fd = fd
        return self

    def __exit__(self, *exc_info: object) -> None:
        fd, self._fd = self._fd, None
        if fd is None:
            return
        with contextlib.suppress(OSError):
            os.ftruncate(fd, 0)
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _read_holder(fd: int) -> LockHolder | None:
    os.lseek(fd, 0, os.SEEK_SET)
    raw = os.read(fd, 4096)
    try:
        record = json.loads(raw)
        return LockHolder(pid=int(record['pid']), started_at=str(record['started_at']))
    except (ValueError, KeyError, TypeError):
        return None


def _write_holder(fd: int, holder: LockHolder) -> None:
    os.ftruncate(fd, 0)
    os.lseek(fd, 0, os.SEEK_SET)
    os.write(fd, json.dumps({'pid': holder.pid, 'started_at': holder.started_at}).encode('utf-8'))
