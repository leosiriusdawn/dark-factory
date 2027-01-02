"""scripts/merge_evidence_readout.py's figures over synthetic rows, each checked against a hand-computed answer.

The rows come from ``merge_verify_rows``, whose payloads the lane's own writers
build. The sections read over a running lane's rows are in
orchestrator/tests/test_merge_evidence_readout.py and its boundary twin.
"""
from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import merge_evidence_readout as readout
import pytest
from merge_verify_rows import (
    Row,
    cancelled,
    cascade,
    finalized,
    heartbeat,
    lease,
    made_new_again,
    observed,
    plan_of,
    queued,
    sent_alone,
    verified,
)
from orchestrator.config import PROJECT_CONFIG_FILENAME
from orchestrator.known_red_wire import CoveredCheck, covered_checks_field
from orchestrator.merge_lane.batch_rule import Kind
from orchestrator.merge_lane.verify_cancellation import VerifyCancelCause

#: A Sunday, 2026-W51; the default window is the seven days that end a day later.
T0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
WINDOW = (T0 - timedelta(days=6), T0 + timedelta(days=1))
COUNTING_PREFIX = '  counting: '

Report = Callable[..., dict[str, list[str]]]


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def sections(out: str) -> dict[str, list[str]]:
    """Each ``-- <title>`` section of the report, with the lines under it."""
    found: dict[str, list[str]] = {}
    for line in out.splitlines():
        if line.startswith(readout.SECTION_PREFIX):
            found[line.removeprefix(readout.SECTION_PREFIX)] = []
        elif found:
            found[next(reversed(found))].append(line)
    return found


@pytest.fixture
def report(make_runs_db, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Report:
    """The report's sections over a runs.db of *rows*, for the window *lo* to *hi*."""
    def run(rows: Iterable[Row], *, lo: datetime = WINDOW[0], hi: datetime = WINDOW[1]) -> dict[str, list[str]]:
        db = make_runs_db(list(rows))
        window = f'{lo.isoformat()}..{hi.isoformat()}'
        code = readout.main(['--db', str(db), '--project-root', str(tmp_path), '--window', window], now=hi)
        captured = capsys.readouterr()
        assert code == 0, captured.err
        return sections(captured.out)
    return run


def counted(lines: list[str]) -> list[str]:
    """A section's lines under its counting rule, which must open it."""
    assert lines and lines[0].startswith(COUNTING_PREFIX), lines
    return lines[1:]


class TestWaiting:
    TO_FIRST_VERIFY = 'queued to first verify, by day of landing'
    TO_LANDED = 'queued to landed, by day of landing'

    def test_a_batch_follower_waits_as_its_owner_does(self, report):
        """Neither request has a merge_dequeued row, which a follower never gets."""
        out = report([
            queued('t1', 'mr-1', at(0)), queued('t2', 'mr-2', at(6)),
            verified('t1', ['mr-1', 'mr-2'], at(40), 30 * 60.0),
            finalized('t1', 'mr-1', at(42)), finalized('t2', 'mr-2', at(43)),
        ])

        waits = 'n 2  p50 7.0min  p90 9.4min  max 10.0min'
        assert counted(out[self.TO_FIRST_VERIFY]) == [f'  2026-12-20  {waits}', f'  overall  {waits}']
        leads = 'n 2  p50 39.5min  p90 41.5min  max 42.0min'
        assert counted(out[self.TO_LANDED]) == [f'  2026-12-20  {leads}', f'  overall  {leads}']

    def test_the_wait_ends_where_the_first_verify_starts_although_that_one_was_cancelled(self, report):
        out = report([
            queued('t1', 'mr-1', at(0)),
            cancelled('t1', at(20), 10 * 60.0, VerifyCancelCause.CASCADE),
            verified('t1', ['mr-1'], at(60), 30 * 60.0),
            finalized('t1', 'mr-1', at(61)),
        ])

        assert counted(out[self.TO_FIRST_VERIFY])[-1] == '  overall  n 1  p50 10.0min  p90 10.0min  max 10.0min'

    def test_a_request_enqueued_again_under_its_id_waits_from_its_first_row(self, report):
        out = report([
            queued('t1', 'mr-1', at(0)), queued('t1', 'mr-1', at(15)),
            verified('t1', ['mr-1'], at(50), 30 * 60.0),
            finalized('t1', 'mr-1', at(51)),
        ])

        assert counted(out[self.TO_FIRST_VERIFY])[-1] == '  overall  n 1  p50 20.0min  p90 20.0min  max 20.0min'
        assert counted(out[self.TO_LANDED])[-1] == '  overall  n 1  p50 51.0min  p90 51.0min  max 51.0min'

    def test_each_utc_day_of_landing_has_its_line_oldest_first_then_the_window(self, report):
        day = 24 * 60
        out = report([
            queued('t1', 'mr-1', at(0)), verified('t1', ['mr-1'], at(30), 20 * 60.0), finalized('t1', 'mr-1', at(31)),
            queued('t2', 'mr-2', at(-day)), verified('t2', ['mr-2'], at(-day + 50), 20 * 60.0),
            finalized('t2', 'mr-2', at(-day + 51)),
        ])

        assert counted(out[self.TO_FIRST_VERIFY]) == [
            '  2026-12-19  n 1  p50 30.0min  p90 30.0min  max 30.0min',
            '  2026-12-20  n 1  p50 10.0min  p90 10.0min  max 10.0min',
            '  overall  n 2  p50 20.0min  p90 28.0min  max 30.0min',
        ]

    def test_a_landing_early_in_the_window_finds_the_rows_from_before_it_and_no_other_figure_reads_them(self, report):
        passed_over = covered_checks_field([CoveredCheck(None, 'tests/test_a.py::test_a', 'tests/test_a.py')])
        out = report([
            queued('t1', 'mr-1', at(-60)),
            verified('t1', ['mr-1'], at(-10), 35 * 60.0, over_known_red=passed_over),
            finalized('t1', 'mr-1', at(5)),
        ], lo=at(0))

        assert counted(out[self.TO_FIRST_VERIFY])[-1] == '  overall  n 1  p50 15.0min  p90 15.0min  max 15.0min'
        assert counted(out[self.TO_LANDED])[-1] == '  overall  n 1  p50 65.0min  p90 65.0min  max 65.0min'
        assert out['verifies that passed over a known red'] == ['  no over_known_red merge_verify rows yet']
        assert out['verifies per landing by day'] == ['  no merge_observation rows yet']

    def test_a_landing_no_verify_names_and_one_with_no_queue_row_are_each_counted_on_their_own_line(self, report):
        out = report([
            queued('t1', 'mr-1', at(0)), finalized('t1', 'mr-1', at(10)),
            verified('t2', ['mr-2'], at(30), 60.0), finalized('t2', 'mr-2', at(31)),
        ])

        assert counted(out[self.TO_FIRST_VERIFY]) == [
            '  overall  n 0', '  no verify that names them: 1', '  no merge_queued row: 1',
        ]
        assert counted(out[self.TO_LANDED]) == [
            '  2026-12-20  n 1  p50 10.0min  p90 10.0min  max 10.0min',
            '  overall  n 1  p50 10.0min  p90 10.0min  max 10.0min',
            '  no merge_queued row: 1',
        ]

    def test_a_request_that_did_not_land_is_not_counted(self, report):
        out = report([
            queued('t1', 'mr-1', at(0)), verified('t1', ['mr-1'], at(30), 60.0, passed=False),
            finalized('t1', 'mr-1', at(31), state='blocked'),
        ])

        for title in (self.TO_FIRST_VERIFY, self.TO_LANDED):
            assert counted(out[title]) == ['  overall  n 0']


class TestWhatACascadeCost:
    TITLE = 'non-dependent verify seconds a cascade cancelled or threw away'
    #: 2026-W53, the instant of the two rows reify's lane wrote.
    SPECIMEN = datetime(2026, 12, 29, 20, 47, 35, tzinfo=UTC)

    def test_a_verify_that_had_passed_counts_its_own_duration_not_the_time_to_the_cascade(self, report):
        """Shaped on reify's two rows: each verify passed some time before the cascade that threw it away."""
        out = report([
            verified('t1', ['mr-1'], self.SPECIMEN - timedelta(seconds=3000), 1005.823),
            verified('t2', ['mr-2'], self.SPECIMEN, 3745.835),
            cascade('t1', 'mr-1', self.SPECIMEN, running=False, elapsed_secs=4549.7),
            cascade('t2', 'mr-2', self.SPECIMEN, running=False, elapsed_secs=3746.3),
        ], hi=self.SPECIMEN + timedelta(hours=1))

        assert counted(out[self.TITLE]) == [
            '  cancelled while running: 0.0s, n 0, on 0 days',
            '  passed, then thrown away: 4751.7s, n 2, on 1 day',
            '    2026-W53  4751.7s, n 2',
        ]

    def test_a_running_verify_counts_its_elapsed_seconds_apart_from_the_passed_ones_per_week(self, report):
        """Two cancels on two days of 2026-W51 and one the week before; one passed verify beside them."""
        day = 24 * 60
        out = report([
            cascade('t1', 'mr-1', at(-7 * day), running=True, elapsed_secs=10.0),
            cascade('t2', 'mr-2', at(-day), running=True, elapsed_secs=100.5),
            cascade('t3', 'mr-3', at(0), running=True, elapsed_secs=30.0),
            verified('t4', ['mr-4'], at(-10), 60.0),
            cascade('t4', 'mr-4', at(0), running=False, elapsed_secs=900.0),
        ], lo=at(-8 * day))

        assert counted(out[self.TITLE]) == [
            '  cancelled while running: 140.5s, n 3, on 3 days',
            '    2026-W50  10.0s, n 1',
            '    2026-W51  130.5s, n 2',
            '  passed, then thrown away: 60.0s, n 1, on 1 day',
            '    2026-W51  60.0s, n 1',
        ]

    def test_a_pass_from_before_the_torn_down_entry_started_is_not_the_one_thrown_away(self, report):
        out = report([
            verified('t1', ['mr-1'], at(-30), 600.0),
            cascade('t1', 'mr-1', at(0), running=False, elapsed_secs=20 * 60.0),
        ])

        assert counted(out[self.TITLE]) == [
            '  cancelled while running: 0.0s, n 0, on 0 days',
            '  passed, then thrown away: 0.0s, n 0, on 0 days',
            '  finished or not started, no passing verify found: 1',
        ]

    def test_a_red_verify_one_that_never_started_and_an_unrecorded_start_are_counted_apart(self, report):
        out = report([
            verified('t1', ['mr-1'], at(-10), 300.0, passed=False),
            cascade('t1', 'mr-1', at(0), running=False, elapsed_secs=900.0),
            cascade('t2', 'mr-2', at(0), running=False, elapsed_secs=None),
            cascade('t3', 'mr-3', at(0), running=True, elapsed_secs=None),
        ])

        assert counted(out[self.TITLE]) == [
            '  cancelled while running: 0.0s, n 0, on 0 days',
            '  passed, then thrown away: 0.0s, n 0, on 0 days',
            '  finished or not started, no passing verify found: 2',
            '  elapsed not recorded: 1',
        ]


def sized_dispatch(minute: float, available: int, kinds: dict[str, Kind]) -> list[Row]:
    """A batch the rule planned as *kinds* from *available* requests: its verify row and its observation."""
    requests, commit = list(kinds), f'{next(iter(kinds))}-batch'
    return [
        verified(f'task-of-{requests[0]}', requests, at(minute), 60.0, merge_sha=commit, available=available),
        observed(requests, at(minute), merge_commit=commit, plan=plan_of(kinds)),
    ]


def new_members(*requests: str) -> dict[str, Kind]:
    return dict.fromkeys(requests, Kind.NEW)


class TestAvailableAndTaken:
    TITLE = 'requests available and taken at dispatch'

    def configure(self, project_root: Path, text: str) -> Path:
        path = project_root / PROJECT_CONFIG_FILENAME
        path.write_text(text, encoding='utf-8')
        return path

    def test_a_dispatch_that_took_all_three_available_beside_one_that_had_one(self, report):
        out = report([
            *sized_dispatch(0, 3, new_members('mr-1', 'mr-2', 'mr-3')),
            *sized_dispatch(10, 1, new_members('mr-4')),
            *sized_dispatch(20, 1, new_members('mr-5')),
            *sized_dispatch(30, 2, new_members('mr-6')),
        ])

        assert counted(out[self.TITLE]) == [
            '  two or more available: 2 of 4 (50.0%)',
            '  reached a cap (12 new, 24 in all): 0 of 4 (0.0%)',
            '  available 1, taken 1: 2',
            '  available 2, taken 1: 1',
            '  available 3, taken 3: 1',
        ]

    def test_a_verify_the_rule_did_not_size_is_no_dispatch(self, report):
        out = report([verified('t1', ['mr-1'], at(0), 60.0)])

        assert counted(out[self.TITLE]) == ['  no chain_depth_reason merge_verify rows yet']

    def test_a_sized_dispatch_with_no_observation_counts_as_available_and_not_in_the_cap_share(self, report):
        out = report([
            *sized_dispatch(0, 2, new_members('mr-1', 'mr-2')),
            verified('t3', ['mr-3', 'mr-4'], at(10), 60.0, merge_sha='unobserved', available=2),
        ])

        assert counted(out[self.TITLE]) == [
            '  two or more available: 2 of 2 (100.0%)',
            '  reached a cap (12 new, 24 in all): 0 of 1 (0.0%)',
            '  available 2, taken 2: 1',
            '  plan not recorded: 1',
        ]

    def test_the_caps_are_the_projects_and_a_cleared_member_is_not_a_new_one(self, report, tmp_path):
        self.configure(tmp_path, 'merge_evidence: {max_fresh: 3}\n')

        out = report([
            *sized_dispatch(0, 3, new_members('mr-1', 'mr-2', 'mr-3')),
            *sized_dispatch(10, 3, {**new_members('mr-4', 'mr-5'), 'mr-6': Kind.CLEARED}),
        ])

        assert '  reached a cap (3 new, 24 in all): 1 of 2 (50.0%)' in out[self.TITLE]

    def test_new_and_cleared_members_reach_the_cap_on_all_members_together(self, report, tmp_path):
        self.configure(tmp_path, 'merge_evidence: {max_total: 3}\n')

        out = report(sized_dispatch(0, 3, {**new_members('mr-1', 'mr-2'), 'mr-3': Kind.CLEARED}))

        assert '  reached a cap (12 new, 3 in all): 1 of 1 (100.0%)' in out[self.TITLE]

    @pytest.mark.parametrize(
        'text', ['merge_evidence: {max_fresh: [', 'merge_evidence: {max_fresh: 0}\n', '- merge_evidence\n'],
        ids=['does not parse', 'refused', 'not a mapping'],
    )
    def test_a_config_that_cannot_be_read_as_one_exits_2_naming_it(
        self, make_runs_db, tmp_path, capsys, text,
    ):
        config = self.configure(tmp_path, text)

        code = readout.main(['--db', str(make_runs_db()), '--project-root', str(tmp_path)], now=T0)

        captured = capsys.readouterr()
        assert code == 2
        assert str(config) in captured.err
        assert captured.out == ''


def red_batch(minute: float, requests: list[str], commit: str) -> list[Row]:
    """A batch whose verify ran a minute and failed at *minute*: its verify row and its observation."""
    return [
        verified(f'task-of-{requests[0]}', requests, at(minute), 60.0, passed=False, merge_sha=commit),
        observed(requests, at(minute), merge_commit=commit, red=True),
    ]


class TestFollowUpVerifies:
    TITLE = 'follow-up verifies of red batches that took the fallback'

    def test_each_member_verified_alone_after_the_red_is_a_follow_up(self, report):
        out = report([
            *red_batch(0, ['mr-1', 'mr-2'], 'red-1'),
            sent_alone(['mr-1', 'mr-2'], at(0), red_commit='red-1'),
            verified('t1', ['mr-1'], at(20), 600.0, merge_sha='alone-1'),
            verified('t2', ['mr-2'], at(40), 900.5, passed=False, merge_sha='alone-2'),
        ])

        assert counted(out[self.TITLE]) == [
            '  1 of 1 red batches took the fallback: 2 follow-up verifies, 1500.5s',
            '    2026-12-20T12:00Z  unscannable  members 2  follow-ups 2  1500.5s',
        ]

    def test_a_verify_two_red_batches_could_claim_counts_once_under_the_earlier(self, report):
        """mr-2 is in both batches, so the second batch's own red verify follows up the first."""
        out = report([
            *red_batch(0, ['mr-1', 'mr-2'], 'red-1'),
            sent_alone(['mr-1', 'mr-2'], at(0), red_commit='red-1'),
            *red_batch(10, ['mr-2', 'mr-3'], 'red-2'),
            sent_alone(['mr-2', 'mr-3'], at(10), red_commit='red-2'),
            verified('t2', ['mr-2'], at(20), 100.0, merge_sha='alone-2'),
            verified('t3', ['mr-3'], at(30), 200.0, merge_sha='alone-3'),
        ])

        assert counted(out[self.TITLE]) == [
            '  2 of 2 red batches took the fallback: 3 follow-up verifies, 360.0s',
            '    2026-12-20T12:00Z  unscannable  members 2  follow-ups 2  160.0s',
            '    2026-12-20T12:10Z  unscannable  members 2  follow-ups 1  200.0s',
        ]

    def test_other_requests_earlier_verifies_cancels_and_the_red_verify_itself_are_no_follow_ups(self, report):
        """The red batch's verify row is stamped a minute after its observation."""
        out = report([
            queued('t1', 'mr-1', at(-60)),
            verified('t1', ['mr-1'], at(-5), 600.0, merge_sha='before'),
            observed(['mr-1', 'mr-2'], at(0), merge_commit='red-1', red=True),
            verified('t1', ['mr-1', 'mr-2'], at(1), 60.0, passed=False, merge_sha='red-1'),
            sent_alone(['mr-1', 'mr-2'], at(1), red_commit='red-1'),
            verified('t9', ['mr-9'], at(10), 600.0, merge_sha='other'),
            cancelled('t1', at(20), 300.0, VerifyCancelCause.CASCADE),
        ])

        assert counted(out[self.TITLE]) == [
            '  1 of 1 red batches took the fallback: 0 follow-up verifies, 0.0s',
            '    2026-12-20T12:00Z  unscannable  members 2  follow-ups 0  0.0s',
        ]

    def test_a_red_batch_of_cleared_members_only_took_the_fallback_too(self, report):
        out = report([
            *red_batch(0, ['mr-1', 'mr-2'], 'red-1'),
            made_new_again(['mr-1', 'mr-2'], at(0), red_commit='red-1'),
            verified('t1', ['mr-1'], at(20), 600.0, merge_sha='next-1'),
        ])

        assert counted(out[self.TITLE]) == [
            '  1 of 1 red batches took the fallback: 1 follow-up verifies, 600.0s',
            '    2026-12-20T12:00Z  all members cleared  members 2  follow-ups 1  600.0s',
        ]
        assert '    fallback: all members cleared: 1' in out['red batches']

    def test_a_red_batch_of_new_and_cleared_members_is_one_fallback_with_its_alone_rows_reason(self, report):
        out = report([
            *red_batch(0, ['mr-1', 'mr-2'], 'red-1'),
            made_new_again(['mr-2'], at(0), red_commit='red-1'),
            sent_alone(['mr-1'], at(0), red_commit='red-1'),
            verified('t1', ['mr-1'], at(20), 600.0, merge_sha='alone-1'),
            verified('t2', ['mr-2'], at(40), 100.0, merge_sha='next-2'),
        ])

        assert counted(out[self.TITLE]) == [
            '  1 of 1 red batches took the fallback: 2 follow-up verifies, 700.0s',
            '    2026-12-20T12:00Z  unscannable  members 2  follow-ups 2  700.0s',
        ]

    def test_a_red_batch_a_scan_took_is_not_counted_on_the_fallback(self, report):
        out = report([
            *red_batch(0, ['mr-1', 'mr-2'], 'red-1'), verified('t1', ['mr-1'], at(20), 600.0, merge_sha='alone-1'),
        ])

        assert counted(out[self.TITLE]) == ['  0 of 1 red batches took the fallback: 0 follow-up verifies, 0.0s']

    def test_with_no_red_batch_there_is_no_row_to_count(self, report):
        assert counted(report([])[self.TITLE]) == ['  no red merge_observation rows yet']


class TestWhereVerifyTimeGoes:
    """A green of 1000 s and a red of 500 s on two hosts, a cascade cancel of 300 s and an adoption cancel of 200 s."""

    BY_ENDING = 'verify seconds by ending'
    BY_HOST = 'verify seconds by host'

    SCENE = (
        queued('t3', 'mr-3', at(0)), queued('t4', 'mr-4', at(0)),
        verified('t1', ['mr-1'], at(30), 1000.0, runner='verify-trial'),
        verified('t2', ['mr-2'], at(40), 500.0, passed=False, runner='laptop'),
        cancelled('t3', at(50), 300.0, VerifyCancelCause.CASCADE, host='verify-trial'),
        cancelled('t4', at(60), 200.0, VerifyCancelCause.TIP_ADOPTED, host='laptop'),
    )
    LANDINGS = (finalized('t1', 'mr-1', at(31)), finalized('t4', 'mr-4', at(60)))

    def test_the_seconds_of_each_ending_are_shares_of_one_total_read_against_the_landings(self, report):
        """2000 s over two landings is 0.28 h each."""
        out = report([*self.SCENE, *self.LANDINGS])

        assert counted(out[self.BY_ENDING]) == [
            '  total: 2000.0s, n 4',
            '  per landing: 0.28 h over 2 landings',
            '  green: 1000.0s (50.0%), n 1',
            '  red: 500.0s (25.0%), n 1',
            '  cascade: 300.0s (15.0%), n 1',
            '  tip_adopted: 200.0s (10.0%), n 1',
        ]

    def test_the_passes_a_cascade_threw_away_are_shown_as_a_part_of_green(self, report):
        out = report([*self.SCENE, cascade('t1', 'mr-1', at(45), running=False, elapsed_secs=1900.0)])

        lines = counted(out[self.BY_ENDING])
        assert lines[0] == '  total: 2000.0s, n 4'
        assert lines[2] == '  green: 1000.0s (50.0%), n 1'
        assert lines[-1] == '  of green, thrown away by a cascade: 1000.0s (50.0%), n 1'

    def test_a_shadow_that_recorded_no_thrown_away_pass_says_zero(self, report):
        out = report([*self.SCENE, cascade('t3', 'mr-3', at(50), running=True, elapsed_secs=300.0)])

        assert out[self.BY_ENDING][-1] == '  of green, thrown away by a cascade: 0.0s (0.0%), n 0'

    def test_a_window_with_no_landing_prints_no_hours_per_landing(self, report):
        assert '  per landing: - over 0 landings' in report(self.SCENE)[self.BY_ENDING]

    def test_a_row_with_no_duration_is_counted_apart(self, report):
        out = report([
            *self.SCENE, verified('t5', ['mr-5'], at(70), 60.0, duration_ms=None),
            cancelled('t6', at(70), None, VerifyCancelCause.ABANDONED),
        ])

        assert counted(out[self.BY_ENDING])[0] == '  total: 2000.0s, n 4'
        assert counted(out[self.BY_ENDING])[-1] == '  not timed: 2'

    def test_each_host_has_its_share_of_the_same_total_with_its_endings_under_it(self, report):
        out = report(self.SCENE)

        assert counted(out[self.BY_HOST]) == [
            '  verify-trial: 1300.0s (65.0%), n 2',
            '    green: 1000.0s (50.0%), n 1',
            '    cascade: 300.0s (15.0%), n 1',
            '  laptop: 700.0s (35.0%), n 2',
            '    red: 500.0s (25.0%), n 1',
            '    tip_adopted: 200.0s (10.0%), n 1',
        ]

    def test_an_adoption_cancel_counts_under_its_recorded_host_else_its_leases_else_apart(self, report):
        out = report([
            queued('t1', 'mr-1', at(0)), queued('t2', 'mr-2', at(0)), queued('t3', 'mr-3', at(0)),
            heartbeat(at(29), [lease('verify-trial', 't1', 'mr-1'), lease('local', 't2', 'mr-2')]),
            cancelled('t1', at(30), 300.0, VerifyCancelCause.TIP_ADOPTED, host='laptop'),
            cancelled('t2', at(30), 200.0, VerifyCancelCause.TIP_ADOPTED, host=None),
            cancelled('t3', at(30), 100.0, VerifyCancelCause.TIP_ADOPTED, host=None),
        ])

        assert [line for line in counted(out[self.BY_HOST]) if not line.startswith('    ')] == [
            '  laptop: 300.0s (50.0%), n 1',
            '  local: 200.0s (33.3%), n 1',
            '  host not recorded: 100.0s (16.7%), n 1',
        ]
