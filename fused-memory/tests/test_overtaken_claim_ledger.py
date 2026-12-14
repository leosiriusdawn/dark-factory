"""The overtaken-claim ledger, ``overtaken_claims.db`` (PRD C7), through its public API only.

plans/fused-recall-relations-and-routes-prd.md C7: runs with their backlog per
kind, judgments (a verdict or a typed failure), the last time each task was
seen unfinished, and the amendment writes; plus the sweep's own lock.
"""

from __future__ import annotations

import os
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from fused_memory.maintenance.link_adjudicator import AdjudicationFailure
from fused_memory.maintenance.overtaken_claim_candidates import (
    ClaimKey,
    ClaimKind,
    ClaimVerdict,
    PriorJudgment,
    UnlandedWrite,
)
from fused_memory.maintenance.overtaken_claim_ledger import (
    LANDED_OUTCOMES,
    LEDGER_FILENAME,
    AmendmentClaim,
    JudgmentRecord,
    OvertakenClaimsLedger,
    SweepLock,
    SweepLockHeld,
    WriteOutcome,
)

T0 = datetime(2026, 12, 1, tzinfo=UTC)
KEY = ClaimKey('dark_factory', 'note-1', ClaimKind.TASK_LINK, 'dark_factory:12')
FILE_KEY = ClaimKey('dark_factory', 'note-2', ClaimKind.FILE_MARKER, 'src/a.py')


@pytest.fixture
def ledger(tmp_path):
    opened = OvertakenClaimsLedger(tmp_path / LEDGER_FILENAME)
    yield opened
    opened.close()


def _verdict(key: ClaimKey = KEY, *, verdict=ClaimVerdict.OVERTAKEN, at=T0, seen='done') -> JudgmentRecord:
    return JudgmentRecord(
        key=key, seen=seen, note_sha256='a' * 64, model='opus', prompt_sha256='b' * 64,
        judged_at=at, verdict=verdict, sentence='The blocker no longer holds.',
    )


def _failure(key: ClaimKey = KEY, *, at=T0) -> JudgmentRecord:
    return JudgmentRecord(
        key=key, seen='done', note_sha256='a' * 64, model='opus', prompt_sha256='b' * 64,
        judged_at=at, failure=AdjudicationFailure.CLI_FAILED, failure_detail='exit 1',
    )


def _finish(ledger, run_id, *, task_link=0, file_marker=0, at=T0):
    ledger.finish_run(
        run_id, finished_at=at, counts={'judged': 1},
        backlog={ClaimKind.TASK_LINK: task_link, ClaimKind.FILE_MARKER: file_marker},
    )


class TestRuns:
    def test_begin_run_returns_a_distinct_id(self, ledger):
        first = ledger.begin_run(started_at=T0)
        second = ledger.begin_run(started_at=T0)
        assert first and second and first != second

    def test_recent_backlogs_are_the_newest_finished_runs_newest_first(self, ledger):
        for day, backlog in enumerate([5, 0, 7, 9]):
            run_id = ledger.begin_run(started_at=T0 + timedelta(days=day))
            _finish(ledger, run_id, task_link=backlog, file_marker=day,
                    at=T0 + timedelta(days=day, hours=1))
        ledger.begin_run(started_at=T0 + timedelta(days=9))  # never finished

        assert ledger.recent_backlogs(ClaimKind.TASK_LINK, 3) == [9, 7, 0]
        assert ledger.recent_backlogs(ClaimKind.FILE_MARKER, 2) == [3, 2]
        assert ledger.recent_backlogs(ClaimKind.TASK_LINK, 10) == [9, 7, 0, 5]

    def test_a_dry_runs_backlog_is_not_recent(self, ledger):
        _finish(ledger, ledger.begin_run(started_at=T0), task_link=4)
        _finish(ledger, ledger.begin_run(started_at=T0, dry_run=True), task_link=6,
                at=T0 + timedelta(hours=1))

        assert ledger.recent_backlogs(ClaimKind.TASK_LINK, 2) == [4]


class TestJudgments:
    def test_latest_verdict_is_the_newest_verdict(self, ledger):
        run_id = ledger.begin_run(started_at=T0)
        ledger.record_judgment(run_id, _verdict(verdict=ClaimVerdict.HOLDS, at=T0))
        ledger.record_judgment(run_id, _verdict(verdict=ClaimVerdict.OVERTAKEN, at=T0 + timedelta(days=2)))

        assert ledger.latest_verdict(KEY) == PriorJudgment(
            verdict=ClaimVerdict.OVERTAKEN, seen='done', judged_at=T0 + timedelta(days=2),
        )

    def test_a_failure_is_not_a_verdict(self, ledger):
        run_id = ledger.begin_run(started_at=T0)
        ledger.record_judgment(run_id, _verdict(verdict=ClaimVerdict.HOLDS, at=T0))
        ledger.record_judgment(run_id, _failure(at=T0 + timedelta(days=1)))

        prior = ledger.latest_verdict(KEY)
        assert prior is not None
        assert prior.verdict is ClaimVerdict.HOLDS
        assert prior.judged_at == T0

    def test_a_failure_reads_back_as_its_failure_label(self, ledger):
        run_id = ledger.begin_run(started_at=T0)
        ledger.record_judgment(run_id, _failure())

        [read] = ledger.run_judgments(run_id)

        assert read.failure is AdjudicationFailure.CLI_FAILED
        assert read.failure_detail == 'exit 1'

    def test_a_failure_alone_leaves_the_claim_unjudged(self, ledger):
        ledger.record_judgment(ledger.begin_run(started_at=T0), _failure())
        assert ledger.latest_verdict(KEY) is None

    def test_a_dry_runs_verdict_binds_nothing(self, ledger):
        ledger.record_judgment(ledger.begin_run(started_at=T0), _verdict(verdict=ClaimVerdict.HOLDS))
        dry = ledger.begin_run(started_at=T0, dry_run=True)
        ledger.record_judgment(dry, _verdict(verdict=ClaimVerdict.OVERTAKEN, at=T0 + timedelta(days=1)))
        ledger.record_judgment(dry, _verdict(FILE_KEY, verdict=ClaimVerdict.OVERTAKEN, seen='a1'))

        prior = ledger.latest_verdict(KEY)
        assert prior is not None
        assert prior.verdict is ClaimVerdict.HOLDS
        assert ledger.latest_verdict(FILE_KEY) is None
        assert [judgment.key for judgment in ledger.run_judgments(dry)] == [KEY, FILE_KEY]

    def test_an_unjudged_key_has_no_verdict(self, ledger):
        assert ledger.latest_verdict(FILE_KEY) is None

    def test_a_judgment_with_both_or_neither_is_refused(self):
        with pytest.raises(
            ValueError, match="verdict=<ClaimVerdict.HOLDS: 'holds'>.*failure=<AdjudicationFailure.CLI_FAILED",
        ):
            JudgmentRecord(
                key=KEY, seen='done', note_sha256='a' * 64, model='opus', prompt_sha256='b' * 64,
                judged_at=T0, verdict=ClaimVerdict.HOLDS, sentence='x',
                failure=AdjudicationFailure.CLI_FAILED,
            )
        with pytest.raises(ValueError, match='verdict=None.*failure=None'):
            JudgmentRecord(
                key=KEY, seen='done', note_sha256='a' * 64, model='opus', prompt_sha256='b' * 64,
                judged_at=T0,
            )


class TestHowTheTaskFinished:
    """A task-link judgment records how its task finished, as the judge saw it."""

    def test_the_latest_verdict_record_is_the_row_latest_verdict_reads(self, ledger):
        run_id = ledger.begin_run(started_at=T0)
        ledger.record_judgment(run_id, _verdict(verdict=ClaimVerdict.HOLDS, at=T0))
        newest = replace(_verdict(at=T0 + timedelta(days=2)), finished_how='merged')
        ledger.record_judgment(run_id, newest)
        ledger.record_judgment(run_id, _failure(at=T0 + timedelta(days=3)))

        record = ledger.latest_verdict_record(KEY)

        assert record == newest
        prior = ledger.latest_verdict(KEY)
        assert prior is not None
        assert (record.verdict, record.seen, record.judged_at) == (prior.verdict, prior.seen, prior.judged_at)

    def test_an_unjudged_key_has_no_verdict_record(self, ledger):
        assert ledger.latest_verdict_record(KEY) is None

    def test_how_the_task_finished_survives_a_close_and_reopen(self, tmp_path):
        path = tmp_path / LEDGER_FILENAME
        first = OvertakenClaimsLedger(path)
        first.record_judgment(first.begin_run(started_at=T0), replace(_verdict(), finished_how='merged'))
        first.close()

        reopened = OvertakenClaimsLedger(path)
        try:
            record = reopened.latest_verdict_record(KEY)
            assert record is not None
            assert record.finished_how == 'merged'
        finally:
            reopened.close()


def _write(
    ledger, run_id, outcome, *, at=T0, key: ClaimKey = KEY, claim=AmendmentClaim.OVERTAKEN,
) -> None:
    ledger.record_write(
        run_id, key, claim, outcome, parent_id=key.note_id,
        amendment_id='amend-1' if outcome in LANDED_OUTCOMES else None, at=at,
    )


class TestUnlandedVerdicts:
    """What the newest verdict's amendment write came to, as latest_verdict reports it."""

    def _overtaken(self, ledger, *, at=T0, key: ClaimKey = KEY) -> str:
        run_id = ledger.begin_run(started_at=at)
        ledger.record_judgment(run_id, _verdict(key, at=at))
        return run_id

    def _prior(self, ledger, key: ClaimKey = KEY) -> PriorJudgment:
        prior = ledger.latest_verdict(key)
        assert prior is not None
        return prior

    def test_a_verdict_never_written_for_is_settled(self, ledger):
        self._overtaken(ledger)

        prior = self._prior(ledger)

        assert (prior.unlanded, prior.failed_writes) == (None, 0)

    def test_a_failed_write_is_retried_and_each_failure_counts(self, ledger):
        run_id = self._overtaken(ledger)
        _write(ledger, run_id, WriteOutcome.FAILED, at=T0)

        assert (self._prior(ledger).unlanded, self._prior(ledger).failed_writes) == (UnlandedWrite.RETRY, 1)

        later = ledger.begin_run(started_at=T0 + timedelta(days=1))
        _write(ledger, later, WriteOutcome.FAILED, at=T0 + timedelta(days=1))

        assert (self._prior(ledger).unlanded, self._prior(ledger).failed_writes) == (UnlandedWrite.RETRY, 2)

    def test_a_withheld_write_is_retried_and_is_no_failure(self, ledger):
        _write(ledger, self._overtaken(ledger), WriteOutcome.WITHHELD)

        prior = self._prior(ledger)

        assert (prior.unlanded, prior.failed_writes) == (UnlandedWrite.RETRY, 0)

    def test_a_stale_input_write_is_judged_again(self, ledger):
        _write(ledger, self._overtaken(ledger), WriteOutcome.STALE_INPUT)

        assert self._prior(ledger).unlanded is UnlandedWrite.REJUDGE

    @pytest.mark.parametrize('landed', [WriteOutcome.WRITTEN, WriteOutcome.ADOPTED])
    def test_a_write_that_landed_after_a_failure_settles_the_verdict(self, ledger, landed):
        run_id = self._overtaken(ledger)
        _write(ledger, run_id, WriteOutcome.FAILED, at=T0)
        _write(ledger, ledger.begin_run(started_at=T0 + timedelta(days=1)), landed, at=T0 + timedelta(days=1))

        assert self._prior(ledger).unlanded is None

    def test_writes_for_an_older_verdict_do_not_count(self, ledger):
        first = self._overtaken(ledger)
        _write(ledger, first, WriteOutcome.FAILED, at=T0)
        _write(ledger, first, WriteOutcome.STALE_INPUT, at=T0)
        newer = self._overtaken(ledger, at=T0 + timedelta(days=1))
        _write(ledger, newer, WriteOutcome.FAILED, at=T0 + timedelta(days=1))

        prior = self._prior(ledger)

        assert (prior.unlanded, prior.failed_writes) == (UnlandedWrite.RETRY, 1)

    def test_a_reopened_amendment_row_is_not_the_verdicts_write(self, ledger):
        run_id = self._overtaken(ledger)
        _write(ledger, run_id, WriteOutcome.FAILED, at=T0, claim=AmendmentClaim.REOPENED)

        prior = self._prior(ledger)

        assert (prior.unlanded, prior.failed_writes) == (None, 0)

    @pytest.mark.parametrize('verdict', [ClaimVerdict.HOLDS, ClaimVerdict.UNCLEAR])
    def test_a_verdict_that_is_not_overtaken_has_nothing_to_write(self, ledger, verdict):
        run_id = ledger.begin_run(started_at=T0)
        ledger.record_judgment(run_id, _verdict(verdict=verdict))
        _write(ledger, run_id, WriteOutcome.FAILED, at=T0)

        prior = self._prior(ledger)

        assert (prior.unlanded, prior.failed_writes) == (None, 0)

    def test_every_write_outcome_either_landed_or_says_what_the_verdict_needs(self, ledger):
        for position, outcome in enumerate(WriteOutcome):
            key = ClaimKey('dark_factory', f'note-{position}', ClaimKind.TASK_LINK, 'dark_factory:12')
            _write(ledger, self._overtaken(ledger, key=key), outcome, key=key)

            unlanded = self._prior(ledger, key).unlanded

            assert (unlanded is None) == (outcome in LANDED_OUTCOMES), outcome


#: The ledger's judgments table and runs table as task 12466 first shipped them.
_FIRST_SCHEMA = """
CREATE TABLE runs (
    run_id TEXT PRIMARY KEY,
    started_at TEXT NOT NULL,
    dry_run INTEGER NOT NULL,
    finished_at TEXT,
    counts_json TEXT
);
CREATE TABLE judgments (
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
    judged_at TEXT NOT NULL
);
"""


class TestAFirstSchemaLedger:
    """A ledger file created before judgments recorded how the task finished still opens."""

    @pytest.fixture
    def first_schema_path(self, tmp_path):
        path = tmp_path / LEDGER_FILENAME
        conn = sqlite3.connect(path)
        conn.executescript(_FIRST_SCHEMA)
        conn.execute(
            "INSERT INTO runs (run_id, started_at, dry_run) VALUES ('run-0', ?, 0)",
            (T0.isoformat(timespec='microseconds'),),
        )
        conn.execute(
            'INSERT INTO judgments (run_id, project_id, note_id, kind, subject, seen, note_sha256, '
            'model, prompt_sha256, verdict, sentence, failure, failure_detail, judged_at) '
            "VALUES ('run-0', ?, ?, ?, ?, 'done', ?, 'opus', ?, 'overtaken', 'Old.', NULL, '', ?)",
            (
                KEY.project_id, KEY.note_id, KEY.kind.value, KEY.subject, 'a' * 64, 'b' * 64,
                T0.isoformat(timespec='microseconds'),
            ),
        )
        conn.commit()
        conn.close()
        return path

    def test_its_rows_read_back_with_no_record_of_how_the_task_finished(self, first_schema_path):
        opened = OvertakenClaimsLedger(first_schema_path)
        try:
            record = opened.latest_verdict_record(KEY)
            assert record is not None
            assert (record.verdict, record.sentence, record.finished_how) == (
                ClaimVerdict.OVERTAKEN, 'Old.', None,
            )
        finally:
            opened.close()

    def test_a_new_judgment_records_how_the_task_finished(self, first_schema_path):
        opened = OvertakenClaimsLedger(first_schema_path)
        try:
            newer = replace(_verdict(at=T0 + timedelta(days=1)), finished_how='found_on_main')
            opened.record_judgment(opened.begin_run(started_at=T0 + timedelta(days=1)), newer)

            assert opened.latest_verdict_record(KEY) == newer
        finally:
            opened.close()


class TestSightings:
    def test_the_newer_unfinished_sighting_wins(self, ledger):
        ledger.record_unfinished('dark_factory:12', T0 + timedelta(days=3))
        ledger.record_unfinished('dark_factory:12', T0 + timedelta(days=1))
        ledger.record_unfinished('dark_factory:12', T0 + timedelta(days=5))

        assert ledger.last_unfinished_at('dark_factory:12') == T0 + timedelta(days=5)

    def test_an_unseen_ref_has_no_sighting(self, ledger):
        assert ledger.last_unfinished_at('reify:7') is None


class TestWrites:
    def test_amendment_history_holds_written_and_adopted_rows_oldest_first(self, ledger):
        run_id = ledger.begin_run(started_at=T0)
        ledger.record_write(
            run_id, KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.STALE_INPUT,
            parent_id='note-1', amendment_id=None, detail='status changed', at=T0,
        )
        ledger.record_write(
            run_id, KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.WRITTEN,
            parent_id='note-1', amendment_id='amend-1', at=T0 + timedelta(hours=1),
        )
        ledger.record_write(
            run_id, KEY, AmendmentClaim.REOPENED, WriteOutcome.ADOPTED,
            parent_id='note-1', amendment_id='amend-2', at=T0 + timedelta(hours=2),
        )
        ledger.record_write(
            run_id, KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.FAILED,
            parent_id='note-1', amendment_id=None, detail='NearDuplicate', at=T0 + timedelta(hours=3),
        )

        history = ledger.amendment_history(KEY)

        assert [(row.claim, row.outcome, row.amendment_id) for row in history] == [
            (AmendmentClaim.OVERTAKEN, WriteOutcome.WRITTEN, 'amend-1'),
            (AmendmentClaim.REOPENED, WriteOutcome.ADOPTED, 'amend-2'),
        ]

    def test_write_rows_hold_every_outcome_with_its_detail_oldest_first(self, ledger):
        run_id = ledger.begin_run(started_at=T0)
        ledger.record_write(
            run_id, KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.STALE_INPUT,
            parent_id='note-1', amendment_id=None, detail='status: judged done, now pending', at=T0,
        )
        ledger.record_write(
            run_id, KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.WRITTEN,
            parent_id='note-1', amendment_id='amend-1', at=T0 + timedelta(hours=1),
        )
        ledger.record_write(
            run_id, FILE_KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.FAILED,
            parent_id='note-2', amendment_id=None, detail='NearDuplicate', at=T0,
        )

        rows = ledger.write_rows(KEY)

        assert [(row.outcome, row.amendment_id, row.detail) for row in rows] == [
            (WriteOutcome.STALE_INPUT, None, 'status: judged done, now pending'),
            (WriteOutcome.WRITTEN, 'amend-1', ''),
        ]

    def test_ledgered_amendment_ids_are_per_parent(self, ledger):
        run_id = ledger.begin_run(started_at=T0)
        ledger.record_write(
            run_id, KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.WRITTEN,
            parent_id='parent-a', amendment_id='amend-1', at=T0,
        )
        ledger.record_write(
            run_id, FILE_KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.ADOPTED,
            parent_id='parent-a', amendment_id='amend-2', at=T0,
        )
        ledger.record_write(
            run_id, FILE_KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.WRITTEN,
            parent_id='parent-b', amendment_id='amend-3', at=T0,
        )

        assert ledger.ledgered_amendment_ids('dark_factory', 'parent-a') == {'amend-1', 'amend-2'}
        assert ledger.ledgered_amendment_ids('reify', 'parent-a') == set()


class TestDurability:
    def test_rows_survive_a_close_and_reopen(self, tmp_path):
        path = tmp_path / LEDGER_FILENAME
        first = OvertakenClaimsLedger(path)
        run_id = first.begin_run(started_at=T0)
        first.record_judgment(run_id, _verdict(FILE_KEY, verdict=ClaimVerdict.UNCLEAR, seen='abc123'))
        first.record_unfinished('dark_factory:12', T0)
        first.record_write(
            run_id, KEY, AmendmentClaim.OVERTAKEN, WriteOutcome.WRITTEN,
            parent_id='note-1', amendment_id='amend-1', at=T0,
        )
        _finish(first, run_id, task_link=4)
        first.close()

        reopened = OvertakenClaimsLedger(path)
        try:
            assert reopened.latest_verdict(FILE_KEY) == PriorJudgment(
                verdict=ClaimVerdict.UNCLEAR, seen='abc123', judged_at=T0,
            )
            assert reopened.last_unfinished_at('dark_factory:12') == T0
            assert [row.amendment_id for row in reopened.amendment_history(KEY)] == ['amend-1']
            assert reopened.recent_backlogs(ClaimKind.TASK_LINK, 1) == [4]
        finally:
            reopened.close()


class TestSweepLock:
    def test_a_held_lock_refuses_a_second_holder_by_path_and_pid(self, tmp_path):
        with SweepLock(tmp_path) as held:
            with pytest.raises(SweepLockHeld) as caught, SweepLock(tmp_path):
                pass
            message = str(caught.value)
            assert str(held.lock_path) in message
            assert str(os.getpid()) in message
            assert 'link-heal' not in message

    def test_a_released_lock_can_be_taken_again(self, tmp_path):
        with SweepLock(tmp_path):
            pass
        with SweepLock(tmp_path) as again:
            assert again.lock_path.parent == tmp_path
