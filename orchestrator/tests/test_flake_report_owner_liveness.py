"""Owner-liveness corroboration of ι's flake-ledger report (task 5875), and how it shows a
won't-fix acceptance of a cancelled owner's row (task 13113).

A stored ``owner_task_id`` is a snapshot.  These tests pin how the report reads each open
row's owner live, counts a DONE or a cancelled/gone owner as a §5.9 breach, and says so
when it could not read.

STRUCTURAL CONSTRAINT — sync and async tests live in strictly separate classes.
``orchestrator/pyproject.toml`` sets no ``asyncio_mode`` (pytest-asyncio STRICT) and
promotes the mark-mismatch warning to an ERROR-level filterwarning, so a sync ``def`` in
an ``@pytest.mark.asyncio`` class is an error.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import fields, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _flake_ledger_fakes import FakeLedgerTaskClient
from _flake_ledger_seed import seed_debt
from shared.task_statuses import OwnerLiveness

from orchestrator.flake_debt_acceptance import DebtAcceptance, accept_debt
from orchestrator.flake_ledger import DebtRow, DueSummary, ensure_schema
from orchestrator.flake_report import (
    DEFAULT_OWNER_READ_BUDGET_SECS,
    DebtReportRow,
    FlakeLedgerReport,
    OwnerReadFailed,
    OwnerStatuses,
    build_report,
    compute_gate_blind,
    compute_non_convergence,
    compute_systemic,
    corroborate_owners,
    is_accepted,
    render_report,
)

NOW = datetime(2026, 11, 16, 12, 0, 0, tzinfo=UTC)


def _row(
    test_id: str,
    owner_task_id: str | None,
    *,
    opened_at: str = '2026-11-14T12:00:00+00:00',
    open_count: int = 1,
) -> DebtRow:
    return DebtRow(
        test_id=test_id,
        project_id='dark_factory',
        opened_at=opened_at,
        resolved_at=None,
        owner_task_id=owner_task_id,
        open_count=open_count,
        prior_resolved_at=None,
        prior_resolving_commit=None,
        last_occurrence_at=opened_at,
    )


class TestOwnerStatuses:
    def test_each_status_classifies_as_the_ledger_classifies_it(self):
        expected = {
            'done': OwnerLiveness.DONE,
            'cancelled': OwnerLiveness.CLOSED,
            'deferred': OwnerLiveness.DEFERRED,
            'pending': OwnerLiveness.OPEN,
            'in-progress': OwnerLiveness.OPEN,
            'blocked': OwnerLiveness.OPEN,
        }
        for status, liveness in expected.items():
            assert OwnerStatuses({'7': status}).liveness('7') is liveness, status

    def test_an_id_the_read_omitted_is_a_corroborated_absence(self):
        assert OwnerStatuses({}).liveness('9') is OwnerLiveness.CLOSED

    def test_the_value_holds_its_own_read_only_copy(self):
        answer = {'7': 'pending'}
        statuses = OwnerStatuses(answer)
        answer['7'] = 'done'
        answer['8'] = 'done'
        assert statuses.liveness('7') is OwnerLiveness.OPEN
        assert statuses.liveness('8') is OwnerLiveness.CLOSED


class TestNonConvergenceOwnerCounts:
    ROWS = [
        _row('t/done_a', '101'),
        _row('t/done_b', '102'),
        _row('t/cancelled', '103'),
        _row('t/gone', '104'),
        _row('t/pending', '105'),
        _row('t/deferred', '106'),
        _row('t/unowned', None),
    ]
    STATUSES = OwnerStatuses({
        '101': 'done',
        '102': 'done',
        '103': 'cancelled',
        '105': 'pending',
        '106': 'deferred',
    })

    def test_done_and_closed_owners_are_counted_separately(self):
        nc = compute_non_convergence(self.ROWS, NOW, owner_statuses=self.STATUSES)
        assert nc.owner_done_tests == 2
        assert nc.owner_closed_tests == 2

    def test_the_other_counts_are_unchanged_by_the_owner_read(self):
        read = compute_non_convergence(self.ROWS, NOW, owner_statuses=self.STATUSES)
        unread = compute_non_convergence(self.ROWS, NOW)
        assert read.unowned_tests == 1
        assert (read.open_tests, read.recurrent_tests, read.over_age_tests) == (
            unread.open_tests, unread.recurrent_tests, unread.over_age_tests,
        )

    def test_not_read_is_none_never_zero(self):
        nc = compute_non_convergence(self.ROWS, NOW)
        assert nc.owner_done_tests is None
        assert nc.owner_closed_tests is None


def _report(open_rows: list[DebtRow], *, age_days: int = 5) -> FlakeLedgerReport:
    def _age(row: DebtRow) -> timedelta:
        return NOW - datetime.fromisoformat(row.opened_at)

    return FlakeLedgerReport(
        db_path=Path('/proj/data/orchestrator/runs.db'),
        db_present=True,
        generated_at=NOW,
        window_since='2026-11-09T12:00:00+00:00',
        open_debt=[DebtReportRow(debt=r, age=_age(r)) for r in open_rows],
        chains=[],
        gate_blind_by_call_site={'merge_gate': compute_gate_blind([])},
        systemic_by_call_site={'merge_gate': compute_systemic([])},
        non_convergence=compute_non_convergence(open_rows, NOW, age_days=age_days),
        due=DueSummary(
            size=0, oldest=None, stale=0, unnamed_stale=0, stale_sample=(), pending_since={},
        ),
    )


_Answer = tuple[Mapping[str, str], Exception | None]


class _Reader:
    """An owner-status reader answering a canned value, recording every call."""

    def __init__(self, answer: _Answer = ({}, None), *, raises: Exception | None = None,
                 hang: bool = False) -> None:
        self.answer = answer
        self.raises = raises
        self.hang = hang
        self.calls: list[list[str]] = []

    async def __call__(self, ids: list[str]) -> _Answer:
        self.calls.append(list(ids))
        if self.hang:
            await asyncio.Event().wait()
        if self.raises is not None:
            raise self.raises
        return self.answer


@pytest.mark.asyncio
class TestCorroborateOwners:
    ROWS = [
        _row('t/a', '202', opened_at='2026-11-01T12:00:00+00:00'),
        _row('t/b', '101'),
        _row('t/c', '202'),
        _row('t/unowned', None),
    ]

    async def test_reads_the_distinct_owners_once_and_counts_them(self):
        reader = _Reader(({'101': 'done', '202': 'pending'}, None))
        out = await corroborate_owners(_report(self.ROWS), reader)
        assert reader.calls == [['101', '202']]
        assert isinstance(out.owner_read, OwnerStatuses)
        assert dict(out.owner_read.statuses) == {'101': 'done', '202': 'pending'}
        assert out.non_convergence.owner_done_tests == 1
        assert out.non_convergence.owner_closed_tests == 0

    async def test_returns_a_new_report_and_keeps_every_other_field(self):
        report = _report(self.ROWS)
        out = await corroborate_owners(report, _Reader(({'101': 'done'}, None)))
        assert out is not report
        assert report.owner_read is None
        for field in fields(report):
            if field.name not in {'owner_read', 'non_convergence'}:
                assert getattr(out, field.name) == getattr(report, field.name), field.name
        assert out.non_convergence.age_threshold_days == 5
        assert out.non_convergence.over_age_tests == report.non_convergence.over_age_tests == 1

    async def test_an_in_band_error_is_a_failed_read(self):
        out = await corroborate_owners(
            _report(self.ROWS), _Reader(({}, RuntimeError('fm down'))),
        )
        assert isinstance(out.owner_read, OwnerReadFailed)
        assert 'fm down' in out.owner_read.error
        assert out.non_convergence.owner_done_tests is None
        assert out.non_convergence.owner_closed_tests is None

    async def test_a_raising_reader_is_a_failed_read_not_a_raise(self):
        out = await corroborate_owners(_report(self.ROWS), _Reader(raises=OSError('refused')))
        assert isinstance(out.owner_read, OwnerReadFailed)
        assert 'refused' in out.owner_read.error

    async def test_a_hung_reader_is_bounded_by_the_budget(self):
        out = await asyncio.wait_for(
            corroborate_owners(_report(self.ROWS), _Reader(hang=True), budget_secs=0.05),
            timeout=5,
        )
        assert isinstance(out.owner_read, OwnerReadFailed)
        assert 'Timeout' in out.owner_read.error
        assert '0.05' in out.owner_read.error

    async def test_a_timeout_the_reader_raises_itself_keeps_its_own_message(self):
        reader = _Reader(raises=TimeoutError('socket read timed out'))
        out = await corroborate_owners(_report(self.ROWS), reader, budget_secs=60)
        assert isinstance(out.owner_read, OwnerReadFailed)
        assert out.owner_read.error == 'TimeoutError: socket read timed out'

    @pytest.mark.parametrize('rows', [[], [_row('t/unowned', None)]])
    async def test_no_owned_rows_reads_nothing_and_counts_zero(self, rows):
        reader = _Reader(({}, None))
        out = await corroborate_owners(_report(rows), reader)
        assert reader.calls == []
        assert out.owner_read == OwnerStatuses({})
        assert out.non_convergence.owner_done_tests == 0
        assert out.non_convergence.owner_closed_tests == 0

    async def test_an_unmeasured_report_is_returned_unread(self, tmp_path):
        report = build_report(tmp_path / 'absent' / 'runs.db', now=NOW)
        reader = _Reader(({}, None))
        out = await corroborate_owners(report, reader)
        assert reader.calls == []
        assert out.owner_read is None


def _corroborated(rows: list[DebtRow], answer: Mapping[str, str] | Exception) -> FlakeLedgerReport:
    """*rows*' report as corroborate_owners returns it when the owner read answers *answer*,
    or raises it."""
    reader = _Reader(raises=answer) if isinstance(answer, Exception) else _Reader((answer, None))
    return asyncio.run(corroborate_owners(_report(rows), reader))


def _open_debt_lines(rendered: str) -> list[str]:
    lines = rendered.splitlines()
    return lines[lines.index('OPEN DEBT') + 2:lines.index('RECURRENCE CHAINS') - 1]


def _row_line(rendered: str, test_id: str) -> str:
    (line,) = [ln for ln in _open_debt_lines(rendered) if test_id in ln]
    return line


_DONE_MARKER = 'OWNER DONE, DEBT CYCLE NOT CLOSED (invariant breach)'
_CLOSED_MARKER = 'OWNER CANCELLED OR GONE (invariant breach)'
_SPECIMEN_6286 = (
    'tests/test_api_curator_cancel.py::'
    'test_two_url_all_unreachable_invalidates_each_session_in_order'
)
_SPECIMEN_6291 = (
    'scripts/tests/test_lms_healthcheck.py::'
    'test_a_vllm_shaped_null_prompt_tokens_details_still_produces_both_latencies'
)


class TestOwnerLivenessRendering:
    MIXED = [
        _row('t/done_a', '101'),
        _row('t/done_b', '102'),
        _row('t/cancelled', '103'),
        _row('t/gone', '104'),
        _row('t/pending', '105'),
        _row('t/deferred', '106'),
    ]
    MIXED_READ = {
        '101': 'done', '102': 'done', '103': 'cancelled', '105': 'pending', '106': 'deferred',
    }

    def test_the_acceptance_specimens_render_as_done_owner_breaches(self):
        rows = [_row(_SPECIMEN_6286, '6286'), _row(_SPECIMEN_6291, '6291')]
        rendered = render_report(_corroborated(rows, {'6286': 'done', '6291': 'done'}))
        for test_id, owner in ((_SPECIMEN_6286, '6286'), (_SPECIMEN_6291, '6291')):
            line = _row_line(rendered, test_id)
            assert f'owner={owner}' in line, line
            assert _DONE_MARKER in line, line
        assert 'owner_done=2' in rendered, rendered
        assert [ln for ln in rendered.splitlines()
                if 'WARNING' in ln and '2 row(s)' in ln and 'DONE de-flake task' in ln], rendered

    def test_cancelled_and_omitted_owners_render_as_closed_owner_breaches(self):
        rows = [_row('t/cancelled', '103'), _row('t/gone', '104')]
        rendered = render_report(_corroborated(rows, {'103': 'cancelled'}))
        assert _CLOSED_MARKER in _row_line(rendered, 't/cancelled')
        assert _CLOSED_MARKER in _row_line(rendered, 't/gone')
        assert 'owner_closed=2' in rendered, rendered

    def test_a_deferred_owner_is_a_note_and_a_pending_owner_is_plain(self):
        rendered = render_report(_corroborated(self.MIXED, self.MIXED_READ))
        deferred = _row_line(rendered, 't/deferred')
        assert '(deferred' in deferred, deferred
        assert 'invariant breach' not in deferred, deferred
        pending = _row_line(rendered, 't/pending')
        assert 'owner=105' in pending, pending
        assert '***' not in pending and '(deferred' not in pending, pending

    def test_the_row_markers_and_the_counts_never_disagree(self):
        report = _corroborated(self.MIXED, self.MIXED_READ)
        rows = _open_debt_lines(render_report(report))
        assert report.non_convergence.owner_done_tests == 2
        assert report.non_convergence.owner_closed_tests == 2
        assert len([ln for ln in rows if 'OWNER DONE' in ln]) == 2
        assert len([ln for ln in rows if 'OWNER CANCELLED OR GONE' in ln]) == 2

    def test_owners_not_consulted_say_so_and_mark_no_row(self):
        rendered = render_report(_report(self.MIXED))
        assert 'owner_done=n/a' in rendered and 'owner_closed=n/a' in rendered, rendered
        assert [ln for ln in rendered.splitlines() if 'owner liveness: not consulted' in ln]
        assert not [ln for ln in _open_debt_lines(rendered) if '***' in ln or '(deferred' in ln]

    def test_a_failed_read_says_so_and_marks_no_row(self):
        rendered = render_report(_corroborated(self.MIXED, RuntimeError('fm down')))
        assert [ln for ln in rendered.splitlines()
                if 'owner liveness: READ FAILED (RuntimeError: fm down)' in ln], rendered
        assert 'owner_done=n/a' in rendered and 'owner_closed=n/a' in rendered, rendered
        assert not [ln for ln in _open_debt_lines(rendered) if '***' in ln or '(deferred' in ln]

    def test_a_successful_read_names_how_many_owners_it_read(self):
        rows = [_row('t/a', '101'), _row('t/b', '102'), _row('t/c', '101')]
        rendered = render_report(_corroborated(rows, {'101': 'pending', '102': 'pending'}))
        assert [ln for ln in rendered.splitlines()
                if 'owner liveness: read live (2 owner(s))' in ln], rendered

    def test_an_unowned_row_renders_as_before_whatever_the_read_says(self):
        rows = [_row('t/orphan', None), _row('t/filing', None), _row('t/owned', '101')]
        report = _corroborated(rows, {'101': 'done'})
        report = replace(report, open_debt=[
            replace(r, pending_since='2026-11-16T11:00:00+00:00')
            if r.debt.test_id == 't/filing' else r
            for r in report.open_debt
        ])
        rendered = render_report(report)
        assert '*** NO OWNER (invariant breach) ***' in _row_line(rendered, 't/orphan')
        assert 'filing pending since' in _row_line(rendered, 't/filing')

    def test_a_corroborated_render_is_byte_deterministic(self):
        report = _corroborated(self.MIXED, self.MIXED_READ)
        assert render_report(report) == render_report(report)

    def test_an_unmeasured_report_prints_no_owner_liveness_line(self, tmp_path):
        report = asyncio.run(
            corroborate_owners(build_report(tmp_path / 'absent' / 'runs.db', now=NOW), _Reader()),
        )
        rendered = render_report(report)
        assert 'NO LEDGER' in rendered, rendered
        assert 'owner liveness' not in rendered, rendered


_RULING = 'Leo 2026-11-11 amendment to Ruling (iii)'
_ACCEPTED = _row('t/accepted', '9291', opened_at='2026-11-01T12:00:00+00:00', open_count=2)
_PLAIN = _row('t/plain', '105')
_LIVE = {'9291': 'cancelled', '105': 'pending'}


def _acceptance(row: DebtRow) -> DebtAcceptance:
    assert row.owner_task_id is not None
    return DebtAcceptance(
        test_id=row.test_id,
        open_count=row.open_count,
        owner_task_id=row.owner_task_id,
        ruling=_RULING,
        accepted_at='2026-11-15T09:00:00+00:00',
    )


def _accepting(report: FlakeLedgerReport, *accepted: DebtRow) -> FlakeLedgerReport:
    """*report* with an acceptance for its cycle and owner attached to each *accepted* row."""
    by_test = {row.test_id: _acceptance(row) for row in accepted}
    return replace(report, open_debt=[
        replace(r, acceptance=by_test.get(r.debt.test_id)) for r in report.open_debt
    ])


def _non_convergence_line(rendered: str) -> str:
    (line,) = [ln for ln in rendered.splitlines() if ln.strip().startswith('open=')]
    return line


class TestAcceptedRows:
    """A won't-fix acceptance retires a cancelled owner's row from the breach marker, the
    OVER-AGE marker and the age and owner counts, but only while the owner reads
    cancelled or gone in a live read."""

    @staticmethod
    def _rendered(
        answer: Mapping[str, str] | Exception | None, *, accept: bool = True,
    ) -> tuple[FlakeLedgerReport, str]:
        report = _report([_ACCEPTED, _PLAIN])
        if accept:
            report = _accepting(report, _ACCEPTED)
        if answer is not None:
            reader = (_Reader(raises=answer) if isinstance(answer, Exception)
                      else _Reader((answer, None)))
            report = asyncio.run(corroborate_owners(report, reader))
        return report, render_report(report)

    def test_an_accepted_row_is_shown_accepted_and_left_out_of_the_counts(self):
        report, rendered = self._rendered(_LIVE)

        assert is_accepted(report.open_debt[0], report.owner_read)
        line = _row_line(rendered, 't/accepted')
        assert 'ACCEPTED' in line and _RULING in line, line
        assert 'OWNER CANCELLED OR GONE' not in line and ' OVER-AGE' not in line, line
        counts = _non_convergence_line(rendered)
        for count in ('over_age=0', 'owner_closed=0', 'accepted=1'):
            assert count in counts, counts
        assert not [ln for ln in rendered.splitlines() if 'cancelled or deleted task' in ln]

    def test_without_an_acceptance_the_row_is_a_breach_as_before(self):
        report, rendered = self._rendered(_LIVE, accept=False)

        assert not is_accepted(report.open_debt[0], report.owner_read)
        line = _row_line(rendered, 't/accepted')
        assert _CLOSED_MARKER in line and line.endswith(' OVER-AGE'), line
        counts = _non_convergence_line(rendered)
        for count in ('over_age=1', 'owner_closed=1', 'accepted=0'):
            assert count in counts, counts

    @pytest.mark.parametrize(
        ('answer', 'accepted_count'),
        [({'9291': 'pending', '105': 'pending'}, 'accepted=0'),
         (None, 'accepted=n/a'),
         (RuntimeError('fm down'), 'accepted=n/a')],
        ids=['owner_un_cancelled', 'owners_not_read', 'owner_read_failed'],
    )
    def test_an_acceptance_is_not_honoured_without_a_closed_owner_read_live(
        self, answer, accepted_count,
    ):
        report, rendered = self._rendered(answer)

        row = report.open_debt[0]
        assert row.acceptance is not None
        assert not is_accepted(row, report.owner_read)
        assert rendered == self._rendered(answer, accept=False)[1]
        line = _row_line(rendered, 't/accepted')
        assert 'ACCEPTED' not in line and line.endswith(' OVER-AGE'), line
        counts = _non_convergence_line(rendered)
        assert 'over_age=1' in counts and accepted_count in counts, counts

    def test_the_counter_leaves_an_accepted_row_out_of_the_age_and_owner_counts(self):
        nc = compute_non_convergence(
            [_ACCEPTED, _PLAIN], NOW, age_days=5, owner_statuses=OwnerStatuses(_LIVE),
            accepted={'t/accepted'},
        )

        assert nc.accepted_tests == 1
        assert (nc.over_age_tests, nc.owner_closed_tests) == (0, 0)
        assert nc.oldest_age == NOW - datetime.fromisoformat(_PLAIN.opened_at)
        assert (nc.open_tests, nc.recurrent_tests, nc.unowned_tests) == (2, 1, 0)

    def test_accepted_ids_change_nothing_when_the_owners_were_not_read(self):
        nc = compute_non_convergence([_ACCEPTED, _PLAIN], NOW, age_days=5, accepted={'t/accepted'})

        assert nc.accepted_tests is None
        assert nc == compute_non_convergence([_ACCEPTED, _PLAIN], NOW, age_days=5)


@pytest.mark.asyncio
class TestAcceptedRowsAsync:
    async def test_build_report_attaches_the_covering_acceptance(self, tmp_path: Path):
        db_path = tmp_path / 'runs.db'
        ensure_schema(db_path)
        for row in (_ACCEPTED, _PLAIN):
            seed_debt(db_path, test_id=row.test_id, opened_at=row.opened_at,
                      owner_task_id=row.owner_task_id, open_count=row.open_count)
        accepted = await accept_debt(
            db_path, _ACCEPTED.test_id, ruling=_RULING,
            task_client=FakeLedgerTaskClient(statuses={'9291': 'cancelled'}), now=NOW,
            owner_read_budget_secs=DEFAULT_OWNER_READ_BUDGET_SECS,
        )
        assert isinstance(accepted, DebtAcceptance)

        report = build_report(db_path, now=NOW)

        assert {r.debt.test_id: r.acceptance for r in report.open_debt} == {
            't/accepted': accepted, 't/plain': None,
        }

    async def test_corroborating_counts_the_accepted_row(self):
        report = _accepting(_report([_ACCEPTED, _PLAIN]), _ACCEPTED)

        out = await corroborate_owners(report, _Reader((_LIVE, None)))

        assert out.non_convergence.accepted_tests == 1
        assert out.non_convergence.owner_closed_tests == 0
        assert out.non_convergence.over_age_tests == 0
