"""The audit's read of the nightly sweep: the earliest exact examination of each baseline link, and the repair backlog.

Every ledger here is a real ``link_heal.db`` written through LinkHealLedger's
writer API (``tests/_triage_audit_fixtures.py::LinkHealBuilder``), so a change
to the examinations, snapshots, adjudications or runs schema fails this suite.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _triage_audit_fixtures import (
    CHILD_TEXT,
    OTHER_PROMPT_SHA256,
    PARENT_TEXT,
    PROJECT,
    SWEEP_MODEL,
    SWEEP_PROMPT_SHA256,
    LinkHealBuilder,
    SweptLink,
    sha,
)

from fused_memory.maintenance import triage_sweep_evidence
from fused_memory.maintenance.link_heal import BasisSource, Verdict
from fused_memory.maintenance.link_heal_ledger import LEDGER_FILENAME, RunSource
from fused_memory.maintenance.triage_sweep_evidence import (
    OVERDUE_AFTER,
    AdjudicatorFingerprint,
    BaselineLink,
    ProjectBacklog,
    SweepEvidenceUnavailable,
    SweepRating,
    first_examinations,
    repair_backlog,
)

pytestmark = pytest.mark.medium

EXPECTED = AdjudicatorFingerprint(model=SWEEP_MODEL, prompt_sha256=SWEEP_PROMPT_SHA256)


def _link(child_id: str = 'c-1', parent_id: str = 'p-1', *, child_text: str = CHILD_TEXT,
          parent_text: str = PARENT_TEXT, project_id: str = PROJECT) -> BaselineLink:
    return BaselineLink(
        project_id=project_id, child_id=child_id, parent_id=parent_id,
        child_sha256=sha(child_text), parent_sha256=sha(parent_text),
    )


@pytest.fixture
def ledger(tmp_path: Path) -> LinkHealBuilder:
    return LinkHealBuilder(tmp_path / LEDGER_FILENAME)


def _one(ledger: LinkHealBuilder, link: BaselineLink):
    (match,) = first_examinations(ledger.path, [link], expected=EXPECTED)
    assert match.link == link
    return match


class TestEarliestExactExamination:
    def test_the_first_sweeps_verdict_stands_never_the_latest(self, ledger: LinkHealBuilder):
        first = ledger.run([SweptLink('c-1', 'p-1', verdict=Verdict.UNRELATED)])
        ledger.run([SweptLink('c-1', 'p-1', verdict=Verdict.SAME)])

        match = _one(ledger, _link())

        assert match.rating is SweepRating.WRONG
        assert match.verdict is Verdict.UNRELATED
        assert match.run_id == first
        assert match.fingerprint == EXPECTED

    def test_the_lowest_examination_id_breaks_a_tie_within_one_run(self, ledger: LinkHealBuilder):
        ledger.run([
            SweptLink('c-1', 'p-1', verdict=Verdict.RELATED),
            SweptLink('c-1', 'p-1', verdict=Verdict.EXTENDS),
        ])

        match = _one(ledger, _link())

        assert match.verdict is Verdict.RELATED
        with closing(sqlite3.connect(ledger.path)) as conn:
            (lowest,) = conn.execute('SELECT MIN(id) FROM examinations').fetchone()
        assert match.examination_id == lowest

    def test_an_examination_at_another_parent_text_never_substitutes(self, ledger: LinkHealBuilder):
        ledger.run([SweptLink('c-1', 'p-1', parent_text=PARENT_TEXT + ' edited', verdict=Verdict.SAME)])

        assert _one(ledger, _link()).rating is SweepRating.MISSING

        ledger.run([SweptLink('c-1', 'p-1', verdict=Verdict.UNRELATED)])
        ledger.run([SweptLink('c-1', 'p-1', child_text=CHILD_TEXT + ' edited', verdict=Verdict.SAME)])

        assert _one(ledger, _link()).verdict is Verdict.UNRELATED

    def test_project_and_both_ids_must_match(self, ledger: LinkHealBuilder):
        ledger.run([
            SweptLink('c-1', 'p-2', verdict=Verdict.SAME),
            SweptLink('c-2', 'p-1', verdict=Verdict.SAME),
            SweptLink('c-1', 'p-1', verdict=Verdict.SAME, project_id='other_project'),
        ])

        assert _one(ledger, _link()).rating is SweepRating.MISSING

    @pytest.mark.parametrize('run', [
        pytest.param({'finished': False}, id='unfinished-sweep'),
        pytest.param({'dry_run': True}, id='dry-run-sweep'),
        pytest.param({'source': RunSource.CORPUS}, id='corpus-plan'),
        pytest.param({'source': RunSource.ADJUDICATOR}, id='adjudicator-plan'),
        pytest.param({'source': RunSource.DETERMINISTIC}, id='deterministic-plan'),
    ])
    def test_only_a_finished_nightly_sweep_counts(self, ledger: LinkHealBuilder, run: dict):
        ledger.run([SweptLink('c-1', 'p-1', verdict=Verdict.UNRELATED)], **run)

        assert _one(ledger, _link()).rating is SweepRating.MISSING

        later = ledger.run([SweptLink('c-1', 'p-1', verdict=Verdict.SAME)])
        match = _one(ledger, _link())
        assert (match.rating, match.run_id) == (SweepRating.USEFUL, later)

    def test_no_examination_is_missing_with_no_identity(self, ledger: LinkHealBuilder):
        ledger.run([SweptLink('c-9', 'p-9')])

        match = _one(ledger, _link())

        assert match.rating is SweepRating.MISSING
        assert (match.examination_id, match.run_id, match.verdict, match.fingerprint) == (
            None, None, None, None,
        )

    def test_matches_come_back_in_input_order(self, ledger: LinkHealBuilder):
        ledger.run([
            SweptLink('c-1', 'p-1', verdict=Verdict.SAME),
            SweptLink('c-2', 'p-1', verdict=Verdict.UNRELATED),
        ])
        links = [_link('c-3'), _link('c-2'), _link('c-1')]

        matches = first_examinations(ledger.path, links, expected=EXPECTED)

        assert [m.link for m in matches] == links
        assert [m.rating for m in matches] == [
            SweepRating.MISSING, SweepRating.WRONG, SweepRating.USEFUL,
        ]


class TestRatingClasses:
    @pytest.mark.parametrize(('verdict', 'rating', 'corrects'), [
        (Verdict.RELATED, SweepRating.WRONG, False),
        (Verdict.UNRELATED, SweepRating.WRONG, False),
        (Verdict.SAME, SweepRating.USEFUL, False),
        (Verdict.SUBSUMED, SweepRating.USEFUL, False),
        (Verdict.EXTENDS, SweepRating.USEFUL, False),
        (Verdict.CORRECTS, SweepRating.USEFUL, True),
        (Verdict.UNCLEAR, SweepRating.UNCLEAR, False),
    ])
    def test_each_verdict_has_its_class(self, ledger, verdict, rating, corrects):
        ledger.run([SweptLink('c-1', 'p-1', verdict=verdict)])

        match = _one(ledger, _link())

        assert (match.rating, match.verdict, match.corrects) == (rating, verdict, corrects)

    @pytest.mark.parametrize('basis', [BasisSource.DETERMINISTIC, BasisSource.COMPLETION_RECORD])
    def test_a_verdictless_basis_is_verdictless(self, ledger: LinkHealBuilder, basis: BasisSource):
        run_id = ledger.run([SweptLink('c-1', 'p-1', verdict=None, basis=basis)])

        match = _one(ledger, _link())

        assert match.rating is SweepRating.VERDICTLESS
        assert (match.run_id, match.verdict, match.fingerprint) == (run_id, None, None)
        assert match.examination_id is not None

    @pytest.mark.parametrize('adjudicator', [
        pytest.param({'prompt_sha256': OTHER_PROMPT_SHA256}, id='other-prompt'),
        pytest.param({'model': 'claude-other-test'}, id='other-model'),
        pytest.param({'prompt_sha256': None}, id='unversioned'),
    ])
    def test_another_adjudicator_is_drifted_and_never_decisive(self, ledger, adjudicator: dict):
        ledger.run([SweptLink('c-1', 'p-1', verdict=Verdict.UNRELATED, **adjudicator)])
        ledger.run([SweptLink('c-1', 'p-1', verdict=Verdict.SAME)])

        match = _one(ledger, _link())

        assert match.rating is SweepRating.DRIFTED
        assert match.verdict is Verdict.UNRELATED
        assert match.fingerprint == AdjudicatorFingerprint(
            model=adjudicator.get('model', SWEEP_MODEL),
            prompt_sha256=adjudicator.get('prompt_sha256', SWEEP_PROMPT_SHA256),
        )


class TestRefusals:
    def test_duplicate_links_are_ambiguous(self, ledger: LinkHealBuilder):
        ledger.run([SweptLink('c-1', 'p-1')])

        with pytest.raises(ValueError, match='duplicate'):
            first_examinations(ledger.path, [_link(), _link('c-2'), _link()], expected=EXPECTED)

    def test_a_missing_file_is_unavailable(self, tmp_path: Path):
        with pytest.raises(SweepEvidenceUnavailable):
            first_examinations(tmp_path / LEDGER_FILENAME, [_link()], expected=EXPECTED)
        with pytest.raises(SweepEvidenceUnavailable):
            repair_backlog(tmp_path / LEDGER_FILENAME, projects=[PROJECT], now=datetime.now(UTC))
        assert not (tmp_path / LEDGER_FILENAME).exists()

    def test_a_ledger_missing_an_added_column_is_unavailable(self, ledger: LinkHealBuilder):
        ledger.run([SweptLink('c-1', 'p-1')])
        with closing(sqlite3.connect(ledger.path)) as conn, conn:
            conn.execute('ALTER TABLE runs DROP COLUMN projects_json')

        with pytest.raises(SweepEvidenceUnavailable, match='projects_json'):
            first_examinations(ledger.path, [_link()], expected=EXPECTED)

    def test_more_links_than_a_page_are_answered_in_bounded_pages(
        self, ledger: LinkHealBuilder, monkeypatch: pytest.MonkeyPatch,
    ):
        verdicts = [Verdict.SAME, Verdict.UNRELATED, Verdict.UNCLEAR, Verdict.CORRECTS, Verdict.RELATED]
        ledger.run([SweptLink(f'c-{n}', 'p-1', verdict=v) for n, v in enumerate(verdicts)])
        links = [_link(f'c-{n}') for n in reversed(range(7))]
        whole = first_examinations(ledger.path, links, expected=EXPECTED)

        monkeypatch.setattr(triage_sweep_evidence, 'PAGE', 2)
        paged = first_examinations(ledger.path, links, expected=EXPECTED)

        assert paged == whole
        assert [m.rating for m in paged][:2] == [SweepRating.MISSING, SweepRating.MISSING]

    def test_reads_change_nothing_on_disk(self, ledger: LinkHealBuilder):
        ledger.run([SweptLink('c-1', 'p-1')], stage=True)
        before = ledger.path.read_bytes()

        first_examinations(ledger.path, [_link()], expected=EXPECTED)
        repair_backlog(ledger.path, projects=[PROJECT], now=datetime.now(UTC))

        assert ledger.path.read_bytes() == before
        # A mode=ro open of a WAL database leaves SQLite's empty -wal/-shm
        # index files behind, which a read-only connection cannot remove; no
        # frame may ever be written to the WAL.
        wal = ledger.path.with_name(LEDGER_FILENAME + '-wal')
        assert not wal.exists() or wal.stat().st_size == 0


class TestRepairBacklog:
    def test_a_pending_heal_older_than_48h_is_overdue(self, ledger: LinkHealBuilder):
        now = datetime.now(UTC)
        sweep = ledger.run([SweptLink('c-1', 'p-1'), SweptLink('c-2', 'p-1')], stage=True)
        ledger.backdate_pending(OVERDUE_AFTER + timedelta(minutes=1), now=now)
        ledger.backdate_run_finish(sweep, now - timedelta(hours=3))
        with closing(sqlite3.connect(ledger.path)) as conn:
            (finished_at,) = conn.execute(
                'SELECT finished_at FROM runs WHERE run_id = ?', (sweep,),
            ).fetchone()

        backlog = repair_backlog(ledger.path, projects=[PROJECT, 'quiet_project'], now=now)

        assert backlog[PROJECT] == ProjectBacklog(
            project_id=PROJECT, overdue_heals=2,
            last_sweep_finished_at=datetime.fromisoformat(finished_at), sweep_overdue=False,
        )
        assert backlog['quiet_project'] == ProjectBacklog(
            project_id='quiet_project', overdue_heals=0, last_sweep_finished_at=None,
            sweep_overdue=True,
        )

    def test_a_younger_heal_is_not_overdue(self, ledger: LinkHealBuilder):
        now = datetime.now(UTC)
        ledger.run([SweptLink('c-1', 'p-1')], stage=True)
        ledger.backdate_pending(OVERDUE_AFTER - timedelta(minutes=1), now=now)

        assert repair_backlog(ledger.path, projects=[PROJECT], now=now)[PROJECT].overdue_heals == 0

    def test_a_stale_sweep_is_overdue_and_dry_or_unfinished_sweeps_do_not_count(
        self, ledger: LinkHealBuilder,
    ):
        now = datetime.now(UTC)
        stale = ledger.run([SweptLink('c-1', 'p-1')])
        ledger.backdate_run_finish(stale, now - OVERDUE_AFTER - timedelta(minutes=1))
        ledger.run([SweptLink('c-1', 'p-1')], dry_run=True)
        ledger.run([SweptLink('c-1', 'p-1')], finished=False)
        ledger.run([SweptLink('c-1', 'p-1')], source=RunSource.CORPUS)

        backlog = repair_backlog(ledger.path, projects=[PROJECT], now=now)[PROJECT]

        assert backlog.sweep_overdue is True
        assert backlog.last_sweep_finished_at == now - OVERDUE_AFTER - timedelta(minutes=1)

    def test_the_backlog_counts_only_its_own_projects_heals(self, ledger: LinkHealBuilder):
        now = datetime.now(UTC)
        ledger.run([SweptLink('c-1', 'p-1', project_id='other_project')], stage=True)
        ledger.backdate_pending(OVERDUE_AFTER * 2, now=now)

        backlog = repair_backlog(ledger.path, projects=[PROJECT, 'other_project'], now=now)

        assert (backlog[PROJECT].overdue_heals, backlog['other_project'].overdue_heals) == (0, 1)
        assert backlog[PROJECT].sweep_overdue is True
