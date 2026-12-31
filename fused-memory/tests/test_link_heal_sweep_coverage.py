"""Which links one scheduled link-heal sweep reads (task 7159).

Every case drives :func:`run_sweep` over the in-process server in
``_link_heal_harness`` with a real ledger on ``tmp_path``. A sweep reads the links
created inside its window; the adjudication cap holds that window until every link
has been asked about; and some links are re-read whatever the window admits. What a
sweep stages, writes and reports is ``test_link_heal_sweep_records.py``'s subject.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _link_heal_calibrations import record_calibration
from _link_heal_harness import (
    ALL_LINK_HEAL_PREFIXES,
    DF,
    PROJECTS,
    REIFY,
    Answer,
    FakeAdjudicator,
    LinkHealHarness,
    RecordingFiler,
    build_harness,
)
from _link_heal_sweeps import (
    ANSWERS,
    BEFORE,
    DAY,
    EXTENDS,
    INSIDE,
    MISFILED,
    NOW,
    OLD,
    SECOND_PROMPT_SHA256,
    STAGED_HEALS,
    TRIAGE_CONTESTED,
    answering_same,
    link_id,
    report_json,
    run_one_sweep,
    seed_corpus,
    seed_sighting,
    sweep_settings,
)

from fused_memory.maintenance.link_adjudicator import AdjudicationFailure
from fused_memory.maintenance.link_heal import HealAction, LinkImage, Verdict
from fused_memory.maintenance.link_heal_executor import RUN_REPORT_ANCHOR
from fused_memory.maintenance.link_heal_ledger import (
    MAX_UNREAD_SWEEPS,
    ActionState,
    Disposition,
    LinkHealLedger,
)
from fused_memory.maintenance.link_heal_sweep import SweepReport
from fused_memory.memory_metadata import PARENT_ID_KEY


@pytest_asyncio.fixture
async def harness(build_memory_service, mock_config, tmp_path):
    built = await build_harness(
        build_memory_service, mock_config, tmp_path, metadata_patch_prefixes=ALL_LINK_HEAL_PREFIXES,
    )
    yield built
    await built.journal.close()


@pytest.fixture
def ledger(tmp_path: Path):
    opened = LinkHealLedger(tmp_path / 'link_heal.db')
    yield opened
    opened.close()


def _window(report: SweepReport, project: str = DF) -> tuple[datetime, datetime]:
    window = report_json(report)['windows'][project]
    return datetime.fromisoformat(window['since']), datetime.fromisoformat(window['until'])


class TestTheWindow:
    @pytest.mark.asyncio
    async def test_the_first_sweep_looks_back_its_window_hours(self, harness, ledger, tmp_path):
        report = await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())

        assert _window(report) == (NOW - DAY, NOW)

    @pytest.mark.asyncio
    async def test_the_next_sweep_starts_where_the_last_one_ended(self, harness, ledger, tmp_path):
        await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())
        later = NOW + timedelta(hours=6)

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(), now=later,
        )

        assert _window(report) == (NOW, later)

    @pytest.mark.asyncio
    async def test_an_explicit_since_overrides_the_watermark(self, harness, ledger, tmp_path):
        await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())
        backlog = datetime(2026, 1, 1, tzinfo=UTC)
        later = NOW + DAY

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            now=later, since=backlog,
        )

        assert _window(report) == (backlog, later)
        assert _window(report, REIFY) == (backlog, later)

    @pytest.mark.asyncio
    async def test_an_explicit_since_reaches_children_the_window_would_miss(
        self, harness, ledger, tmp_path,
    ):
        seed_corpus(harness)

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            since=datetime(2026, 9, 1, tzinfo=UTC),
        )

        assert OLD in {record.child_id for record in ledger.run_records(report.plan_run_id)}

    @pytest.mark.asyncio
    async def test_an_incomplete_sweep_does_not_advance_the_watermark(
        self, harness, ledger, tmp_path,
    ):
        await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())
        second = NOW + DAY
        seed_sighting(harness, 1, 'an unjudgeable sighting', '2026-11-02T12:00:00+00:00')
        failing = FakeAdjudicator(lambda _text: AdjudicationFailure.CLI_FAILED)

        incomplete = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=failing, now=second,
        )
        assert not incomplete.complete
        third = second + DAY

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=FakeAdjudicator(lambda _text: Verdict.SAME), now=third,
        )

        assert _window(report) == (NOW, third)

    @pytest.mark.asyncio
    async def test_a_sweep_whose_plan_stopped_holds_every_projects_window(
        self, harness, ledger, tmp_path,
    ):
        """A stopped plan run rolls its examinations back, so a window it completed would
        pass links nobody examined."""
        await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())
        child = _seed_late(harness, 1, DF_LATE)

        stopped = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=answering_same(), now=NOW + DAY,
            plan_path_for=lambda _run_id: tmp_path / 'missing' / 'plan.json',
        )

        assert stopped.view.plan.counts.stopped_by is not None
        windows = report_json(stopped)['windows']
        assert {project: windows[project]['complete'] for project in PROJECTS} == dict.fromkeys(
            PROJECTS, False,
        )
        assert {ledger.sweep_watermark(project) for project in PROJECTS} == {NOW}
        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=answering_same(), now=NOW + 2 * DAY,
        )
        assert _examined(ledger, report) == {child}

    @pytest.mark.asyncio
    async def test_an_incomplete_first_sweep_leaves_its_whole_window_for_the_next(
        self, harness, ledger, tmp_path,
    ):
        child = seed_sighting(harness, 1, 'an unjudgeable sighting', INSIDE)
        failing = FakeAdjudicator(lambda _text: AdjudicationFailure.CLI_FAILED)
        first = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=failing,
        )
        assert not first.complete
        second = NOW + DAY

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=FakeAdjudicator(lambda _text: Verdict.SAME), now=second,
        )

        assert _window(report) == (NOW - DAY, second)
        assert child in {record.child_id for record in ledger.run_records(report.plan_run_id)}

    @pytest.mark.asyncio
    async def test_a_one_project_sweep_leaves_the_other_projects_window_open(
        self, harness, ledger, tmp_path,
    ):
        same = FakeAdjudicator(lambda _text: Verdict.SAME)
        await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())
        child = seed_sighting(
            harness, 1, 'a reify sighting', (NOW + timedelta(hours=2)).isoformat(), project=REIFY,
        )
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(projects=(DF,)), filer=RecordingFiler(),
            adjudicate=same, now=NOW + timedelta(hours=6),
        )
        last = NOW + timedelta(hours=12)

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=same, now=last,
        )

        assert _window(report) == (NOW + timedelta(hours=6), last)
        assert _window(report, REIFY) == (NOW, last)
        assert child in {record.child_id for record in ledger.run_records(report.plan_run_id)}

    @pytest.mark.asyncio
    async def test_a_project_no_sweep_has_completed_leaves_the_others_start_alone(
        self, harness, ledger, tmp_path,
    ):
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(projects=(DF,)),
            filer=RecordingFiler(),
        )
        later = NOW + timedelta(hours=6)

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(), now=later,
        )

        assert _window(report) == (NOW, later)
        assert _window(report, REIFY) == (later - DAY, later)

    @pytest.mark.asyncio
    async def test_a_project_with_an_old_watermark_leaves_the_others_start_alone(
        self, harness, ledger, tmp_path,
    ):
        """A project whose first sweep, from an old start, never completed is read from
        that start again, and drags no other project back to it."""
        df_child = seed_sighting(harness, 1, 'a judged sighting', INSIDE)
        reify_child = seed_sighting(harness, 2, 'an old reify sighting', BEFORE, project=REIFY)
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(projects=(DF,)),
            filer=RecordingFiler(), adjudicate=answering_same(),
        )
        old_start = datetime(2026, 9, 1, tzinfo=UTC)
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(projects=(REIFY,)),
            filer=RecordingFiler(), since=old_start,
            adjudicate=FakeAdjudicator(lambda _text: AdjudicationFailure.CLI_FAILED),
        )

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=answering_same(), now=NOW + DAY,
        )

        assert _window(report) == (NOW, NOW + DAY)
        assert _window(report, REIFY) == (old_start, NOW + DAY)
        examined = {record.child_id for record in ledger.run_records(report.plan_run_id)}
        assert reify_child in examined
        assert df_child not in examined

    @pytest.mark.asyncio
    async def test_a_later_since_does_not_skip_the_gap_before_it(self, harness, ledger, tmp_path):
        same = FakeAdjudicator(lambda _text: Verdict.SAME)
        await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())
        child = seed_sighting(harness, 1, 'a gap sighting', (NOW + timedelta(hours=2)).isoformat())
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=same, now=NOW + timedelta(hours=6), since=NOW + timedelta(hours=4),
        )
        nightly = NOW + timedelta(hours=12)

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=same, now=nightly,
        )

        assert _window(report) == (NOW, nightly)
        assert child in {record.child_id for record in ledger.run_records(report.plan_run_id)}

    @pytest.mark.asyncio
    async def test_a_complete_sweep_says_so(self, harness, ledger, tmp_path):
        seed_corpus(harness)

        report = await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())

        assert report.complete


DF_LATE = 'a late dark_factory sighting'
REIFY_LATE = 'a late reify sighting'


def _seed_late(harness: LinkHealHarness, n: int, text: str, *, project: str = DF) -> str:
    """A sighting created after the sweep at NOW and before the one at NOW + DAY."""
    created = (NOW + timedelta(hours=n)).isoformat()
    return seed_sighting(harness, n, text, created, project=project)


class TestCompletenessIsPerProject:
    """A sweep at NOW completes both projects; the next leaves one link in DF undecided."""

    @pytest.mark.defect('explore:20261230T225940:2')
    @pytest.mark.asyncio
    async def test_a_failed_read_in_one_project_leaves_the_others_watermark_advancing(
        self, harness, ledger, tmp_path,
    ):
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
        )
        harness.mem0.read_failures.add(_seed_late(harness, 1, DF_LATE))
        _seed_late(harness, 2, REIFY_LATE, project=REIFY)

        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
            adjudicate=answering_same(), now=NOW + DAY,
        )

        assert ledger.sweep_watermark(REIFY) == NOW + DAY

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unjudged', ['failed', 'capped'])
    async def test_an_unjudged_link_holds_only_its_own_project(
        self, harness, ledger, tmp_path, unjudged,
    ):
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
        )
        _seed_late(harness, 1, DF_LATE)
        _seed_late(harness, 2, REIFY_LATE, project=REIFY)
        if unjudged == 'capped':
            _seed_late(harness, 3, DF_LATE)
        answers = {
            DF_LATE: AdjudicationFailure.CLI_FAILED if unjudged == 'failed' else Verdict.SAME,
            REIFY_LATE: Verdict.SAME,
        }

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(max_adjudications=2),
            filer=RecordingFiler(), adjudicate=FakeAdjudicator(answers.__getitem__), now=NOW + DAY,
        )

        counts = report.view.plan.counts
        assert (counts.adjudication_failed, counts.adjudication_capped) == (
            (1, 0) if unjudged == 'failed' else (0, 1)
        )
        assert ledger.sweep_watermark(REIFY) == NOW + DAY
        assert ledger.sweep_watermark(DF) == NOW


class TestTheAdjudicationCap:
    @staticmethod
    def _seed_five(harness: LinkHealHarness) -> None:
        for n in range(5):
            seed_sighting(harness, n, f'a capped sighting {n}', INSIDE)

    @pytest.mark.asyncio
    async def test_a_capped_sweep_is_partial_and_its_report_says_how_many_waited(
        self, harness, ledger, tmp_path,
    ):
        self._seed_five(harness)
        fake = answering_same()

        report = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(max_adjudications=2),
            filer=RecordingFiler(), adjudicate=fake,
        )

        assert len(fake.pairs) == 2
        assert report.view.plan.counts.adjudication_capped == 3
        assert report.complete is False
        assert 'adjudication capped 3' in report.report_path.read_text()

    @pytest.mark.asyncio
    async def test_the_window_holds_until_every_link_has_been_asked(
        self, harness, ledger, tmp_path,
    ):
        self._seed_five(harness)
        settings = sweep_settings(max_adjudications=2)
        first = await run_one_sweep(
            harness, ledger, tmp_path, settings=settings, filer=RecordingFiler(), adjudicate=answering_same(),
        )
        second_fake = answering_same()

        second = await run_one_sweep(
            harness, ledger, tmp_path, settings=settings, filer=RecordingFiler(),
            adjudicate=second_fake, now=NOW + DAY,
        )

        assert _window(second)[0] == _window(first)[0]
        assert second.view.plan.counts.adjudications_reused == 2
        assert len(second_fake.pairs) == 2
        assert second.complete is False
        third_fake = answering_same()

        third = await run_one_sweep(
            harness, ledger, tmp_path, settings=settings, filer=RecordingFiler(),
            adjudicate=third_fake, now=NOW + 2 * DAY,
        )

        assert len(third_fake.pairs) == 1
        assert third.complete is True
        assert _window(third)[0] == _window(first)[0]
        fourth = await run_one_sweep(
            harness, ledger, tmp_path, settings=settings, filer=RecordingFiler(),
            adjudicate=answering_same(), now=NOW + 3 * DAY,
        )
        assert _window(fourth)[0] == _window(third)[1]


class TestAnUnreadLinkIsCarried:
    """A failed read does not hold its project's window: the link is re-read by later
    sweeps until a complete one has read it, or given up on after a bound."""

    async def _swept_then_seeded_unreadable(self, harness, ledger, tmp_path) -> str:
        """After a complete sweep at NOW, a DF sighting whose read fails."""
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
        )
        child = _seed_late(harness, 1, DF_LATE)
        harness.mem0.read_failures.add(child)
        return child

    async def _night(
        self, harness, ledger, tmp_path, n: int, *, adjudicate: FakeAdjudicator | None = None,
        filer: RecordingFiler | None = None,
    ) -> SweepReport:
        """The sweep at NOW + (n - 1) days; night 1 is the sweep at NOW."""
        return await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=filer or RecordingFiler(),
            adjudicate=adjudicate or answering_same(), now=NOW + (n - 1) * DAY,
        )

    @pytest.mark.asyncio
    async def test_it_is_examined_by_the_next_sweep_although_its_window_completed(
        self, harness, ledger, tmp_path,
    ):
        child = await self._swept_then_seeded_unreadable(harness, ledger, tmp_path)
        second = await self._night(harness, ledger, tmp_path, 2)
        assert ledger.sweep_watermark(DF) == NOW + DAY
        assert report_json(second)['unread'] == {'carried': 1, 'not_carried': 0, 'given_up': []}
        harness.mem0.read_failures.discard(child)

        third = await self._night(harness, ledger, tmp_path, 3)

        assert _window(third)[0] == NOW + DAY
        assert _examined(ledger, third) == {child}
        fourth = await self._night(harness, ledger, tmp_path, 4)
        assert _examined(ledger, fourth) == set()

    @pytest.mark.asyncio
    async def test_a_carried_link_read_but_left_unjudged_is_examined_again(
        self, harness, ledger, tmp_path,
    ):
        """The window night 3 holds starts after the link was created, so only carrying
        it on brings it back."""
        child = await self._swept_then_seeded_unreadable(harness, ledger, tmp_path)
        await self._night(harness, ledger, tmp_path, 2)
        harness.mem0.read_failures.discard(child)
        await self._night(
            harness, ledger, tmp_path, 3,
            adjudicate=FakeAdjudicator(lambda _text: AdjudicationFailure.CLI_FAILED),
        )
        assert ledger.sweep_watermark(DF) == NOW + DAY

        fourth = await self._night(harness, ledger, tmp_path, 4)

        (record,) = ledger.run_records(fourth.plan_run_id)
        assert (record.child_id, record.verdict) == (child, Verdict.SAME)

    @pytest.mark.asyncio
    async def test_a_link_that_never_reads_is_given_up_after_the_bound_and_named(
        self, harness, ledger, tmp_path,
    ):
        child = await self._swept_then_seeded_unreadable(harness, ledger, tmp_path)
        for night in range(2, MAX_UNREAD_SWEEPS + 1):
            report = await self._night(harness, ledger, tmp_path, night)
            assert ledger.sweep_watermark(DF) == NOW + (night - 1) * DAY
            assert report_json(report)['unread'] == {'carried': 1, 'not_carried': 0, 'given_up': []}
        filer = RecordingFiler()

        last = await self._night(harness, ledger, tmp_path, MAX_UNREAD_SWEEPS + 1, filer=filer)

        given_up = [{'project': DF, 'child_id': child, 'failures': MAX_UNREAD_SWEEPS}]
        assert ledger.sweep_watermark(DF) == NOW + MAX_UNREAD_SWEEPS * DAY
        assert report_json(last)['unread'] == {
            'carried': 0, 'not_carried': 0, 'given_up': given_up,
        }
        assert child in last.report_path.read_text()
        (escape,) = [escape for escape in filer.escapes if escape.anchor == RUN_REPORT_ANCHOR]
        assert escape.detail['unread']['given_up'] == given_up
        after = await self._night(harness, ledger, tmp_path, MAX_UNREAD_SWEEPS + 2)
        assert after.view.plan.counts.read_failed == 0

    @pytest.mark.asyncio
    async def test_a_link_given_up_inside_a_held_window_is_still_read_while_it_holds(
        self, harness, ledger, tmp_path,
    ):
        """Giving a link up stops only the carrying: the window an unjudged link holds
        still admits it, so it needs no ``--since``."""
        child = await self._swept_then_seeded_unreadable(harness, ledger, tmp_path)
        _seed_late(harness, 2, 'a sighting never judged')

        async def unjudged_night(n: int) -> SweepReport:
            return await self._night(
                harness, ledger, tmp_path, n,
                adjudicate=FakeAdjudicator(lambda _text: AdjudicationFailure.CLI_FAILED),
            )

        nights = [await unjudged_night(n) for n in range(2, MAX_UNREAD_SWEEPS + 2)]
        given_up = report_json(nights[-1])['unread']['given_up']
        assert [link['child_id'] for link in given_up] == [child]
        assert ledger.sweep_watermark(DF) == NOW
        harness.mem0.read_failures.discard(child)

        after = await unjudged_night(MAX_UNREAD_SWEEPS + 2)

        assert child in _examined(ledger, after)

    @pytest.mark.asyncio
    async def test_a_dry_run_does_not_carry_the_link_it_could_not_read_and_says_so(
        self, harness, ledger, tmp_path,
    ):
        await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler(),
        )
        child = seed_sighting(harness, 1, 'an old sighting', BEFORE)
        harness.mem0.read_failures.add(child)

        dry = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(dry_run=True),
            filer=RecordingFiler(), adjudicate=answering_same(), now=NOW + timedelta(hours=6),
            since=datetime(2026, 9, 1, tzinfo=UTC),
        )

        assert dry.view.plan.counts.read_failed == 1
        assert report_json(dry)['unread'] == {'carried': 0, 'not_carried': 1, 'given_up': []}
        harness.mem0.read_failures.discard(child)
        nightly = await self._night(harness, ledger, tmp_path, 2)
        assert _examined(ledger, nightly) == set()


def _examined(ledger: LinkHealLedger, report: SweepReport) -> set[str]:
    return {record.child_id for record in ledger.run_records(report.plan_run_id)}


def _answering_late(late: Answer) -> FakeAdjudicator:
    """The corpus's answers, and *late* for the sighting created after the sweep at NOW."""
    return FakeAdjudicator({**ANSWERS, DF_LATE: late}.__getitem__)


def _window_missed(report: SweepReport) -> None:
    """DF's window in the run no longer admits the INSIDE children."""
    since, _until = _window(report)
    assert since > datetime.fromisoformat(INSIDE)


class TestASweepRevisitsHealsThatEndedUnwritten:
    """A heal that ended withheld, stale or failed leaves its link unhealed, and
    the watermark has moved past its child: the next sweep re-reads that link
    anyway (task 9602)."""

    @pytest.mark.asyncio
    async def test_a_heal_withheld_after_a_recalibration_is_healed_by_the_next_sweep(
        self, harness, ledger, tmp_path,
    ):
        seed_corpus(harness)
        record_calibration(ledger, passed=False)
        first = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
        )
        assert first.apply_run_id is None
        record_calibration(ledger, passed=True, prompt_sha256=SECOND_PROMPT_SHA256)
        second_prompt = FakeAdjudicator(ANSWERS.__getitem__, prompt_sha256=SECOND_PROMPT_SHA256)
        second = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            adjudicate=second_prompt, now=NOW + DAY,
        )
        assert {row.state for row in ledger.run_actions(first.plan_run_id)} == {
            ActionState.WITHHELD_UNCALIBRATED,
        }
        _window_missed(second)

        third = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            adjudicate=FakeAdjudicator(ANSWERS.__getitem__, prompt_sha256=SECOND_PROMPT_SHA256),
            now=NOW + 2 * DAY,
        )

        _window_missed(third)
        records = {r.child_id: r for r in ledger.run_records(third.plan_run_id)}
        assert set(records) == {MISFILED, EXTENDS, TRIAGE_CONTESTED}
        assert {r.prompt_sha256 for r in records.values()} == {SECOND_PROMPT_SHA256}
        assert third.apply_run_id is not None
        applied = {
            (row.planned.child_id, row.planned.action)
            for row in ledger.applied_actions(third.apply_run_id)
        }
        assert applied == STAGED_HEALS
        assert PARENT_ID_KEY not in harness.mem0.payload(DF, MISFILED)
        assert report_json(third)['revisited'] == {
            'count': 3,
            'rows': [{'project': DF, 'state': 'withheld_uncalibrated', 'count': 3}],
        }

    @pytest.mark.asyncio
    async def test_a_heal_skipped_stale_is_re_examined_at_the_new_texts_and_healed(
        self, harness, ledger, tmp_path,
    ):
        seed_corpus(harness)
        record_calibration(ledger, passed=True)
        first = await run_one_sweep(harness, ledger, tmp_path, settings=sweep_settings(), filer=RecordingFiler())
        harness.mem0.payload(DF, link_id('bbbbbbbb', 0))['data'] = 'the misfiled parent, edited'
        second = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + DAY,
        )
        (stale,) = [
            row for row in ledger.run_actions(first.plan_run_id) if row.planned.child_id == MISFILED
        ]
        assert stale.state is ActionState.SKIPPED_STALE
        assert stale.detail == {'stale_field': 'parent_sha256'}
        _window_missed(second)

        third = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + 2 * DAY,
        )

        _window_missed(third)
        assert {r.child_id for r in ledger.run_records(third.plan_run_id)} == {MISFILED}
        (fresh,) = ledger.run_actions(third.plan_run_id)
        assert (fresh.planned.child_id, fresh.planned.action) == (MISFILED, HealAction.DETACH)
        assert fresh.planned.parent_sha256 != stale.planned.parent_sha256
        assert fresh.state is ActionState.APPLIED
        assert fresh.executed_run_id == third.apply_run_id
        assert PARENT_ID_KEY not in harness.mem0.payload(DF, MISFILED)

    @pytest.mark.asyncio
    async def test_a_failed_heal_is_re_examined_and_written_by_the_next_sweep(
        self, harness, ledger, tmp_path,
    ):
        failed, first = await _a_failed_sweep_heal(harness, ledger, tmp_path)

        second = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + DAY,
        )

        _window_missed(second)
        assert {r.child_id for r in ledger.run_records(second.plan_run_id)} == {
            failed.planned.child_id,
        }
        assert second.apply_run_id is not None
        (healed,) = ledger.applied_actions(second.apply_run_id)
        assert healed.planned.child_id == failed.planned.child_id
        assert healed.action_id != failed.action_id
        assert LinkImage.from_metadata(
            harness.mem0.payload(DF, failed.planned.child_id),
        ) == healed.planned.post_image

    @pytest.mark.asyncio
    async def test_a_complete_sweep_revisits_a_heal_once(self, harness, ledger, tmp_path):
        failed, _first = await _a_failed_sweep_heal(harness, ledger, tmp_path)
        second = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + DAY,
        )
        assert report_json(second)['revisited']['count'] == 1
        assert second.view.plan.counts.complete

        third = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + 2 * DAY,
        )

        assert report_json(third)['revisited'] == {'count': 0, 'rows': []}
        assert ledger.run_records(third.plan_run_id) == []
        assert ledger.sweep_revisits(PROJECTS) == []
        assert failed.planned.child_id not in {
            row.planned.child_id for row in ledger.executed_actions(third.plan_run_id)
        }

    @pytest.mark.asyncio
    async def test_an_incomplete_sweep_leaves_the_revisit_for_the_next(
        self, harness, ledger, tmp_path,
    ):
        failed, _first = await _a_failed_sweep_heal(harness, ledger, tmp_path)
        child = failed.planned.child_id
        harness.mem0.read_failures.add(child)
        _seed_late(harness, 1, DF_LATE)
        second = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            adjudicate=_answering_late(AdjudicationFailure.CLI_FAILED), now=NOW + DAY,
        )
        assert not second.view.plan.counts.complete
        assert ledger.sweep_watermark(DF) == NOW
        assert report_json(second)['revisited']['count'] == 1
        assert second.apply_run_id is not None
        assert ledger.applied_actions(second.apply_run_id) == []
        assert PARENT_ID_KEY in harness.mem0.payload(DF, child)
        harness.mem0.read_failures.discard(child)

        third = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            adjudicate=_answering_late(Verdict.SAME), now=NOW + 2 * DAY,
        )

        assert report_json(third)['revisited']['count'] == 1
        assert third.apply_run_id is not None
        (healed,) = ledger.applied_actions(third.apply_run_id)
        assert healed.planned.child_id == child
        assert LinkImage.from_metadata(harness.mem0.payload(DF, child)) == healed.planned.post_image

    @pytest.mark.asyncio
    async def test_a_revisited_heal_whose_link_was_unread_is_carried_and_healed(
        self, harness, ledger, tmp_path,
    ):
        """A complete sweep settles the heal although it could not read its link: the
        link is carried as unread instead, so the next sweep still heals it."""
        failed, _first = await _a_failed_sweep_heal(harness, ledger, tmp_path)
        child = failed.planned.child_id
        harness.mem0.read_failures.add(child)
        second = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + DAY,
        )
        assert report_json(second)['revisited']['count'] == 1
        assert ledger.sweep_watermark(DF) == NOW + DAY
        harness.mem0.read_failures.discard(child)

        third = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + 2 * DAY,
        )

        assert report_json(third)['revisited']['count'] == 0
        assert third.apply_run_id is not None
        (healed,) = ledger.applied_actions(third.apply_run_id)
        assert healed.planned.child_id == child
        assert LinkImage.from_metadata(harness.mem0.payload(DF, child)) == healed.planned.post_image

    @pytest.mark.asyncio
    async def test_a_dry_run_revisit_does_not_settle_it(self, harness, ledger, tmp_path):
        failed, _first = await _a_failed_sweep_heal(harness, ledger, tmp_path)
        child = failed.planned.child_id
        writes_before = harness.mem0.write_count
        dry = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True, dry_run=True),
            filer=RecordingFiler(), now=NOW + DAY,
        )
        assert report_json(dry)['revisited']['count'] == 1
        (restaged,) = ledger.run_actions(dry.plan_run_id)
        assert restaged.planned.child_id == child
        assert restaged.dry_run_only
        assert harness.mem0.write_count == writes_before

        third = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + 2 * DAY,
        )

        assert report_json(third)['revisited']['count'] == 1
        (record,) = ledger.run_records(third.plan_run_id)
        assert (record.child_id, record.disposition) == (child, Disposition.ALREADY_PENDING)
        assert third.apply_run_id is not None
        (healed,) = ledger.applied_actions(third.apply_run_id)
        assert healed.action_id == restaged.action_id
        assert LinkImage.from_metadata(harness.mem0.payload(DF, child)) == healed.planned.post_image

    @pytest.mark.asyncio
    async def test_a_revisited_child_that_is_no_longer_a_link_is_settled_by_one_sweep(
        self, harness, ledger, tmp_path,
    ):
        """The revisit set is bounded: a child detached since (by hand, or by a write
        that landed late) reads as no link, records nothing and is not revisited
        again once a complete sweep has re-read it."""
        failed, _first = await _a_failed_sweep_heal(harness, ledger, tmp_path)
        child = failed.planned.child_id
        harness.mem0.payload(DF, child).pop(PARENT_ID_KEY)

        second = await run_one_sweep(
            harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
            now=NOW + DAY,
        )

        _window_missed(second)
        assert report_json(second)['revisited']['count'] == 1
        assert second.view.plan.counts.complete
        assert ledger.run_records(second.plan_run_id) == []
        assert ledger.run_actions(second.plan_run_id) == []
        assert ledger.sweep_revisits(PROJECTS) == []


async def _a_failed_sweep_heal(harness, ledger, tmp_path):
    """Night 1, calibrated and writing, with one detach write failing: the heal
    that failed, and night 1's report."""
    seed_corpus(harness)
    record_calibration(ledger, passed=True)
    harness.mem0.write_failures['delete_payload'] = 1
    first = await run_one_sweep(
        harness, ledger, tmp_path, settings=sweep_settings(writes=True), filer=RecordingFiler(),
    )
    (failed,) = [
        row for row in ledger.run_actions(first.plan_run_id) if row.state is ActionState.FAILED
    ]
    assert failed.planned.action is HealAction.DETACH
    return failed, first
