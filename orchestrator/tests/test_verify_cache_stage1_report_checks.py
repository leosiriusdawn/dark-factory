"""The report's two check modes: πR, its newest run measured every section and filed, and πC, the capstone is due
(plans/verify-result-cache-prd-a7-per-test.md A7.10, A7.20).

Every record is written by its real writer, or is that writer's JSON edited where no run can produce the case.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from _fake_task_server import FakeTaskServer
from _scene_git import git
from _stage1_figures_fixtures import FixtureRepo, observed_pass_at, plain_pass_at
from _stage1_report_fixtures import PassSpec, observed_test
from click.testing import CliRunner, Result
from shared.finding_area import load_area_map
from shared.testing_sockets import refused_port

from orchestrator.cli import main
from orchestrator.config import GitConfig
from orchestrator.predicate_output import PREDICATE_NOTE_MAX_PAYLOAD_CHARS
from orchestrator.verify_cache.defect_filing import (
    Filed,
    FilingRun,
    FilingState,
    Instrument,
    file_rows,
    run_record_path,
)
from orchestrator.verify_cache.observation_store import ObservationStore, store_of
from orchestrator.verify_cache.source_model import RULE_VERSION
from orchestrator.verify_cache.stage1.capstone_anchor import (
    ANCHOR_AFTER_LIVE,
    CAPSTONE_PASSES,
    CAPSTONE_WAIT,
    CONFIG_FILE,
)
from orchestrator.verify_cache.stage1_report import (
    AWAITING_PRODUCER_SECTIONS,
    FIGURE_SECTION_NAMES,
    FilingAttempted,
    FilingInterrupted,
    FilingNotAttempted,
    FilingOutcome,
    KeyingRecord,
    ReadSummary,
    ReportRunRecord,
    SectionRecord,
    report_record_path,
)
from orchestrator.verify_cache.stage1_report_checks import (
    CHECK_EXITS,
    CheckAnswer,
    ReportCondition,
    capstone_check,
    report_check,
    run_capstone_check,
    run_report_check,
)
from orchestrator.verify_cache.stage1_report_limits import FILING_CAP
from orchestrator.verify_cache.stage1_states import SectionState

pytestmark = pytest.mark.medium

RAN_AT = datetime(2026, 12, 14, 6, 0, tzinfo=UTC)
R1_NAMES = ('table_1', 'table_2', 'table_3', 'failed_unobserved_too', 'table_4')
EVERY_SECTION = (*R1_NAMES, *FIGURE_SECTION_NAMES, *AWAITING_PRODUCER_SECTIONS)
NOTHING_FILED = Filed((), server_answered=True, lookup_failure=None, submitted=0)
ATTEMPTED_NOTHING = FilingAttempted(NOTHING_FILED)

LIVE_YAML = (
    'git:\n  offline_lane_commands:\n'
    '    - name: verify-cache-observe\n      command: orchestrator verify-cache observe-run\n'
)
LIVE_AT = datetime(2026, 12, 12, 9, 0, tzinfo=UTC)
ANCHOR_START = datetime.combine(LIVE_AT.date() + ANCHOR_AFTER_LIVE, datetime.min.time(), UTC)
DUE = ANCHOR_START + CAPSTONE_WAIT
USABLE = PassSpec(observations={'alpha': [observed_test('tests/test_t.py::test_t')]})
HEAD = 'a' * 40


@pytest.fixture
def repo(tmp_path: Path) -> FixtureRepo:
    return FixtureRepo.create(tmp_path)


def _write_report(
    checkout: Path,
    states: Mapping[str, SectionState] = MappingProxyType({}),
    filing: FilingOutcome = ATTEMPTED_NOTHING,
) -> None:
    """A report run record through its writer: every section measured, the awaiting ones awaiting their producer,
    unless *states* says otherwise."""

    def state_of(name: str) -> SectionState:
        default = SectionState.NO_PRODUCER if name in AWAITING_PRODUCER_SECTIONS else SectionState.MEASURED
        return states.get(name, default)

    sections = {name: SectionRecord(state_of(name), 0, None, None) for name in EVERY_SECTION}
    ReportRunRecord(
        at=RAN_AT,
        run_id='verify-cache-report-1',
        read=ReadSummary(),
        sections=MappingProxyType(sections),
        filing=filing,
        filing_run_record=run_record_path(checkout, Instrument.REPORT),
        keying=KeyingRecord(SectionState.MEASURED, RULE_VERSION),
    ).write(report_record_path(checkout))


async def _f1_attempt(checkout: Path, url: str) -> None:
    """F1's run record through file_rows: one attempt that submitted nothing."""
    run = FilingRun(checkout, Instrument.REPORT, 'verify-cache-report-1', RAN_AT, load_area_map(checkout))
    await file_rows(url, [], cap=FILING_CAP, since_last_filing_hours=24.0, run=run)


async def _answered_attempt(checkout: Path) -> None:
    with FakeTaskServer().serve() as server:
        await _f1_attempt(checkout, server.url)


def _edit_f1(checkout: Path, edit: Callable[[dict[str, Any]], None]) -> None:
    path = run_record_path(checkout, Instrument.REPORT)
    document = json.loads(path.read_text())
    edit(document)
    path.write_text(json.dumps(document))


def _note(output: str) -> tuple[list[str], dict[str, Any]]:
    """The printed lines before the note, and the note; every one of them a lane-inert comment."""
    lines = output.splitlines()
    assert lines, output
    *comments, last = lines
    assert all(line.startswith('# ') for line in comments), comments
    assert len(last) <= PREDICATE_NOTE_MAX_PAYLOAD_CHARS, last
    note = json.loads(last)
    assert json.dumps(note, separators=(',', ':')) == last
    return comments, note


def _snapshot(*roots: Path) -> dict[Path, bytes]:
    return {
        path: path.read_bytes()
        for root in roots
        for path in ([root] if root.is_file() else sorted(root.rglob('*')) if root.exists() else [])
        if path.is_file()
    }


# --- πR -----------------------------------------------------------------------------------------


class TestReportCheckPasses:
    @pytest.mark.asyncio
    async def test_every_section_measured_and_an_answered_attempt_within_cap_with_every_row_ticketed_passes(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _write_report(repo.checkout)
        await _answered_attempt(repo.checkout)

        finding = report_check(repo.checkout)
        status = run_report_check(repo.checkout)

        assert finding.answer is CheckAnswer.PASS, finding.reasons
        assert status == 0 == CHECK_EXITS[CheckAnswer.PASS]
        _, note = _note(capsys.readouterr().out)
        assert note['answer'] == 'pass'
        assert note['missing'] == []

    @pytest.mark.asyncio
    async def test_a_newest_run_that_did_not_attempt_passes_on_an_earlier_attempt_on_record(
        self, repo: FixtureRepo,
    ) -> None:
        await _answered_attempt(repo.checkout)
        _write_report(repo.checkout, filing=FilingNotAttempted('F1 waits for its window'))

        assert report_check(repo.checkout).answer is CheckAnswer.PASS

    @pytest.mark.asyncio
    async def test_rows_held_already_keyed_or_awaiting_a_ticket_with_nothing_filed_still_pass(
        self, repo: FixtureRepo,
    ) -> None:
        _write_report(repo.checkout)
        await _answered_attempt(repo.checkout)

        def every_row_waits(document: dict[str, Any]) -> None:
            attempt = document['last_attempt']
            attempt['counts'] = {
                **{state.value: 0 for state in FilingState},
                FilingState.HELD.value: 2, FilingState.ALREADY_KEYED.value: 1, FilingState.AWAITING_TICKET.value: 1,
            }
            attempt['submitted'] = 1
            attempt['unticketed'] = 0

        _edit_f1(repo.checkout, every_row_waits)

        assert report_check(repo.checkout).answer is CheckAnswer.PASS


class TestReportCheckNotYet:
    def _not_yet(self, checkout: Path, condition: ReportCondition, capsys: pytest.CaptureFixture[str]) -> dict[str, Any]:
        finding = report_check(checkout)
        assert finding.answer is CheckAnswer.NOT_YET, finding
        assert run_report_check(checkout) == os.EX_TEMPFAIL == CHECK_EXITS[CheckAnswer.NOT_YET]
        comments, note = _note(capsys.readouterr().out)
        assert note['answer'] == 'not yet'
        assert note['missing'] == [condition.value], note
        assert comments
        return note

    @pytest.mark.asyncio
    async def test_no_report_record_yet(self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str]) -> None:
        await _answered_attempt(repo.checkout)
        self._not_yet(repo.checkout, ReportCondition.SECTIONS_MEASURED, capsys)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('name', 'state'),
        [
            ('table_4', SectionState.INPUT_UNREADABLE),
            ('table_1', SectionState.NO_PRODUCER),
            ('landings', SectionState.NOT_YET_KEYED),
            ('observing_cost', SectionState.INPUT_UNREADABLE),
            (AWAITING_PRODUCER_SECTIONS[-1], SectionState.FIGURES_FAILED),
        ],
        ids=['table-4', 'table-1-no-producer', 'landings', 'observing-cost-unreadable', 'by-reason-failed'],
    )
    async def test_a_section_not_measured_is_named(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str], name: str, state: SectionState,
    ) -> None:
        _write_report(repo.checkout, {name: state})
        await _answered_attempt(repo.checkout)
        note = self._not_yet(repo.checkout, ReportCondition.SECTIONS_MEASURED, capsys)
        assert note['unmeasured'] == [name]

    @pytest.mark.asyncio
    async def test_no_f1_attempt_yet(self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str]) -> None:
        _write_report(repo.checkout, filing=FilingNotAttempted('F1 refused the rows'))
        self._not_yet(repo.checkout, ReportCondition.LOOKUP_ANSWERED, capsys)

    @pytest.mark.asyncio
    async def test_an_interrupted_newest_filing_is_not_hidden_by_an_older_attempt(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        await _answered_attempt(repo.checkout)
        _write_report(repo.checkout, filing=FilingInterrupted('OSError: disk full'))
        self._not_yet(repo.checkout, ReportCondition.LOOKUP_ANSWERED, capsys)

    @pytest.mark.asyncio
    @pytest.mark.defect('review:13333:a04ffd1c3bfe')
    async def test_an_unanswered_lookup_carries_its_failure(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _write_report(repo.checkout)
        with refused_port() as port:
            await _f1_attempt(repo.checkout, f'http://127.0.0.1:{port}')
        failure = json.loads(run_record_path(repo.checkout, Instrument.REPORT).read_text())['last_attempt']['failure']
        assert failure

        finding = report_check(repo.checkout)

        assert any(failure in reason for reason in finding.reasons), finding.reasons
        note = self._not_yet(repo.checkout, ReportCondition.LOOKUP_ANSWERED, capsys)
        assert ReportCondition.ROWS_TICKETED.value not in note['missing']

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'edit',
        [
            lambda document: document['last_attempt'].update(submitted=FILING_CAP + 1),
            lambda document: document['last_attempt'].update(submitted=2, unticketed=1),
            lambda document: (document.update(format=1), document['last_attempt'].pop('unticketed')),
        ],
        ids=['over-cap', 'unticketed', 'unticketed-unknown'],
    )
    async def test_an_attempt_that_did_not_ticket_every_row_it_submitted(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str], edit: Callable[[dict[str, Any]], None],
    ) -> None:
        _write_report(repo.checkout)
        await _answered_attempt(repo.checkout)
        _edit_f1(repo.checkout, edit)
        self._not_yet(repo.checkout, ReportCondition.ROWS_TICKETED, capsys)

    @pytest.mark.asyncio
    async def test_a_long_list_of_unmeasured_sections_is_shortened_and_counted_to_fit_the_note(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _write_report(repo.checkout, dict.fromkeys(EVERY_SECTION, SectionState.INPUT_UNREADABLE))
        await _answered_attempt(repo.checkout)
        note = self._not_yet(repo.checkout, ReportCondition.SECTIONS_MEASURED, capsys)
        assert note['more'] > 0
        assert len(note['unmeasured']) + note['more'] == len(EVERY_SECTION)
        assert note['unmeasured'] == list(EVERY_SECTION[: len(note['unmeasured'])])


class TestReportCheckUnreadable:
    @pytest.mark.asyncio
    async def test_a_report_record_that_cannot_be_read(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        await _answered_attempt(repo.checkout)
        path = report_record_path(repo.checkout)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('not json')

        assert run_report_check(repo.checkout) == 1 == CHECK_EXITS[CheckAnswer.UNREADABLE]
        comments, note = _note(capsys.readouterr().out)
        assert note['answer'] == 'unreadable'
        assert any(str(path) in line for line in comments)

    def test_an_f1_record_that_cannot_be_read(self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str]) -> None:
        _write_report(repo.checkout)
        path = run_record_path(repo.checkout, Instrument.REPORT)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('not json')

        assert run_report_check(repo.checkout) == 1
        _, note = _note(capsys.readouterr().out)
        assert note['answer'] == 'unreadable'


@pytest.mark.asyncio
async def test_the_report_check_writes_nothing(repo: FixtureRepo, capsys: pytest.CaptureFixture[str]) -> None:
    _write_report(repo.checkout, {'table_4': SectionState.INPUT_UNREADABLE})
    await _answered_attempt(repo.checkout)
    data = repo.checkout / 'data'
    before = _snapshot(data)

    run_report_check(repo.checkout)

    assert _snapshot(data) == before
    capsys.readouterr()


# --- πC -----------------------------------------------------------------------------------------


def _main(repo: FixtureRepo) -> str:
    return git(repo.checkout, 'symbolic-ref', '--short', 'HEAD')


def _store(repo: FixtureRepo) -> ObservationStore:
    store = store_of(repo.checkout)
    assert isinstance(store, ObservationStore), store
    return store


def _usable_since_anchor(store: ObservationStore, count: int) -> None:
    for n in range(count):
        observed_pass_at(store, USABLE, HEAD, ANCHOR_START + timedelta(hours=n))


def _gone_live(repo: FixtureRepo) -> None:
    repo.commit_on_main_at({CONFIG_FILE: LIVE_YAML}, 'observation goes live', LIVE_AT)


class TestCapstoneCheck:
    @pytest.mark.asyncio
    async def test_fourteen_days_and_ten_usable_observed_passes_since_the_anchor_pass(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _gone_live(repo)
        _usable_since_anchor(_store(repo), CAPSTONE_PASSES)

        finding = await capstone_check(repo.checkout, _main(repo), DUE)
        status = await run_capstone_check(repo.checkout, _main(repo), DUE)

        assert finding.answer is CheckAnswer.PASS, finding.reasons
        assert status == 0
        comments, note = _note(capsys.readouterr().out)
        assert note['answer'] == 'pass'
        assert (note['anchor'], note['passes'], note['needed']) == (
            ANCHOR_START.date().isoformat(), CAPSTONE_PASSES, CAPSTONE_PASSES,
        )
        assert note['due'] == DUE.isoformat()
        assert any(line.startswith('# Capstone anchor:') for line in comments)

    @pytest.mark.asyncio
    async def test_short_of_fourteen_days_is_not_yet(self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str]) -> None:
        _gone_live(repo)
        _usable_since_anchor(_store(repo), CAPSTONE_PASSES)

        status = await run_capstone_check(repo.checkout, _main(repo), DUE - timedelta(seconds=1))

        assert status == os.EX_TEMPFAIL
        comments, note = _note(capsys.readouterr().out)
        assert (note['answer'], note['passes']) == ('not yet', CAPSTONE_PASSES)
        assert any(line.startswith('# Capstone anchor:') for line in comments)

    @pytest.mark.asyncio
    async def test_short_of_ten_usable_observed_passes_is_not_yet_and_plain_passes_do_not_count(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _gone_live(repo)
        store = _store(repo)
        _usable_since_anchor(store, CAPSTONE_PASSES - 1)
        for n in range(3):
            plain_pass_at(store, HEAD, ANCHOR_START + timedelta(days=1, hours=n), ['alpha'])

        status = await run_capstone_check(repo.checkout, _main(repo), DUE + timedelta(days=30))

        assert status == os.EX_TEMPFAIL
        comments, note = _note(capsys.readouterr().out)
        assert (note['answer'], note['passes']) == ('not yet', CAPSTONE_PASSES - 1)
        assert any(str(CAPSTONE_PASSES - 1) in line for line in comments)

    @pytest.mark.asyncio
    async def test_no_anchor_is_not_yet(self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str]) -> None:
        _usable_since_anchor(_store(repo), CAPSTONE_PASSES)

        status = await run_capstone_check(repo.checkout, _main(repo), DUE)

        assert status == os.EX_TEMPFAIL
        comments, note = _note(capsys.readouterr().out)
        assert (note['answer'], note['anchor']) == ('not yet', None)
        assert note['passes'] is None
        assert any('no anchor yet' in line for line in comments)

    @pytest.mark.asyncio
    async def test_a_malformed_pass_record_is_unreadable(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _gone_live(repo)
        run_dir = observed_pass_at(_store(repo), USABLE, HEAD, ANCHOR_START)
        (run_dir / 'pass.json').write_text('{"format": 2}')

        assert await run_capstone_check(repo.checkout, _main(repo), DUE) == 1
        _, note = _note(capsys.readouterr().out)
        assert note['answer'] == 'unreadable'

    @pytest.mark.asyncio
    async def test_a_directory_in_no_checkout_has_no_store_and_is_unreadable(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        nowhere = tmp_path / 'nowhere'
        nowhere.mkdir()

        assert await run_capstone_check(nowhere, 'main', DUE) == 1
        _, note = _note(capsys.readouterr().out)
        assert note['answer'] == 'unreadable'

    @pytest.mark.asyncio
    async def test_a_main_ref_git_cannot_read_is_unreadable(
        self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _gone_live(repo)

        assert await run_capstone_check(repo.checkout, 'no-such-ref', DUE) == 1
        _, note = _note(capsys.readouterr().out)
        assert note['answer'] == 'unreadable'

    @pytest.mark.asyncio
    async def test_the_capstone_check_writes_nothing(self, repo: FixtureRepo, capsys: pytest.CaptureFixture[str]) -> None:
        _gone_live(repo)
        _usable_since_anchor(_store(repo), 2)
        _write_report(repo.checkout)
        await _answered_attempt(repo.checkout)
        data = repo.checkout / 'data'
        before = _snapshot(data)

        await run_capstone_check(repo.checkout, _main(repo), DUE)

        assert _snapshot(data) == before
        capsys.readouterr()


# --- the CLI: `verify-cache report --check` and `--capstone-check`, run with no config from the main checkout ---

DEFAULT_MAIN = GitConfig.model_fields['main_branch'].default
LONG_AGO = datetime(2026, 1, 1, 9, 0, tzinfo=UTC)
LONG_AGO_ANCHOR = datetime.combine(LONG_AGO.date() + ANCHOR_AFTER_LIVE, datetime.min.time(), UTC)


class TestCli:
    @pytest.fixture(autouse=True)
    def _no_config(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv('ORCH_CONFIG_PATH', raising=False)

    def _invoke(self, monkeypatch: pytest.MonkeyPatch, cwd: Path, *flags: str) -> Result:
        monkeypatch.chdir(cwd)
        result = CliRunner().invoke(main, ['verify-cache', 'report', *flags])
        assert not report_record_path(cwd).exists() or flags == ('--check',)
        return result

    def _answered(self, result: Result, exit_code: int) -> dict[str, Any]:
        assert result.exit_code == exit_code, result.output
        _, note = _note(result.stdout)
        return note

    def test_check_passes(self, repo: FixtureRepo, monkeypatch: pytest.MonkeyPatch) -> None:
        _write_report(repo.checkout)
        asyncio.run(_answered_attempt(repo.checkout))
        before = _snapshot(repo.checkout / 'data')

        note = self._answered(self._invoke(monkeypatch, repo.checkout, '--check'), 0)

        assert note['answer'] == 'pass'
        assert _snapshot(repo.checkout / 'data') == before

    def test_check_is_not_yet_with_no_report_run(self, repo: FixtureRepo, monkeypatch: pytest.MonkeyPatch) -> None:
        note = self._answered(self._invoke(monkeypatch, repo.checkout, '--check'), os.EX_TEMPFAIL)
        assert note['answer'] == 'not yet'
        assert not report_record_path(repo.checkout).exists()

    def test_check_cannot_read_a_report_record_that_is_not_json(
        self, repo: FixtureRepo, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        path = report_record_path(repo.checkout)
        path.parent.mkdir(parents=True)
        path.write_text('not json')

        note = self._answered(self._invoke(monkeypatch, repo.checkout, '--check'), 1)

        assert note['answer'] == 'unreadable'
        assert path.read_text() == 'not json'

    def test_capstone_check_passes(self, repo: FixtureRepo, monkeypatch: pytest.MonkeyPatch) -> None:
        git(repo.checkout, 'branch', '-M', DEFAULT_MAIN)
        repo.commit_on_main_at({CONFIG_FILE: LIVE_YAML}, 'observation goes live', LONG_AGO)
        for n in range(CAPSTONE_PASSES):
            observed_pass_at(_store(repo), USABLE, HEAD, LONG_AGO_ANCHOR + timedelta(hours=n))

        note = self._answered(self._invoke(monkeypatch, repo.checkout, '--capstone-check'), 0)

        assert (note['answer'], note['passes']) == ('pass', CAPSTONE_PASSES)

    def test_capstone_check_is_not_yet_with_no_anchor(self, repo: FixtureRepo, monkeypatch: pytest.MonkeyPatch) -> None:
        git(repo.checkout, 'branch', '-M', DEFAULT_MAIN)

        note = self._answered(self._invoke(monkeypatch, repo.checkout, '--capstone-check'), os.EX_TEMPFAIL)

        assert (note['answer'], note['anchor']) == ('not yet', None)

    def test_capstone_check_cannot_read_a_malformed_pass(self, repo: FixtureRepo, monkeypatch: pytest.MonkeyPatch) -> None:
        git(repo.checkout, 'branch', '-M', DEFAULT_MAIN)
        run_dir = observed_pass_at(_store(repo), USABLE, HEAD, LONG_AGO_ANCHOR)
        (run_dir / 'pass.json').write_text('{"format": 2}')

        note = self._answered(self._invoke(monkeypatch, repo.checkout, '--capstone-check'), 1)

        assert note['answer'] == 'unreadable'

    def test_both_flags_are_a_usage_error(self, repo: FixtureRepo, monkeypatch: pytest.MonkeyPatch) -> None:
        result = self._invoke(monkeypatch, repo.checkout, '--check', '--capstone-check')
        assert result.exit_code == 2, result.output
        assert '--check' in result.output and '--capstone-check' in result.output

    @pytest.mark.parametrize('flag', ['--check', '--capstone-check'])
    def test_a_directory_in_no_checkout_prints_why_and_exits_1(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: str,
    ) -> None:
        nowhere = tmp_path / 'nowhere'
        nowhere.mkdir()

        result = self._invoke(monkeypatch, nowhere, flag)

        assert result.exit_code == 1, result.output
        lines = result.stdout.splitlines()
        assert lines and all(line.startswith('# ') for line in lines), lines
