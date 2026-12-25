"""The known-red fix task's text: the search's findings as the book's note, and the composed brief (PRD §6.8, D10)."""
from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from _known_red_fakes import file_check

from orchestrator.merge_lane.causing_landing import Candidate, LandingSearch, UnsettledReason
from orchestrator.merge_lane.culprit_scan import CheckStatus
from orchestrator.merge_lane.known_red import ArmSource, KnownRed, plain_brief
from orchestrator.merge_lane.known_red_brief import compose_brief, search_note
from orchestrator.merge_test_schedule.leaks import LeakClass

FILE = 'pkg/tests/test_probe.py'
L = 'a' * 40
SHAS = ('1' * 40, '2' * 40, '3' * 40)
FIRST_RED = SHAS[-1]
LANE = tuple(Candidate(sha=sha, task_id=str(101 + n), via_lane=True, file_left_out=True) for n, sha in enumerate(SHAS))
DIRECT = Candidate(sha=SHAS[1], task_id=None, via_lane=False, file_left_out=None)
T, U = file_check('t'), file_check('u')
NOW = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)


def found(
    *,
    cause: Candidate | None = None,
    left: CheckStatus | None = CheckStatus.PASS,
    reason: UnsettledReason | None = None,
    candidates: Sequence[Candidate] = LANE,
) -> LandingSearch:
    return LandingSearch(
        episode_id='e1', file=FILE, last_green_sha=L, first_red_sha=FIRST_RED, candidates=tuple(candidates),
        left_endpoint=left, cause=cause, runs=(), unsettled_reason=reason,
    )


def entry(check=T, *, last_green: str | None = L) -> KnownRed:
    return KnownRed(
        check=check, collects=True, episode_id='e1', first_red_sha=FIRST_RED, last_green_sha=last_green,
        armed_by=ArmSource.ROOT_CONTROL, armed_at=NOW, fix_task_id=None, passed_over=0, expired_at=None,
    )


class TestSearchNote:
    def test_a_lane_cause_names_the_file_the_landing_its_task_the_range_and_the_class(self):
        for cls in (LeakClass.SCHEDULE, LeakClass.RAN_AND_PASSED):
            note = search_note([(found(cause=LANE[2]), cls)])

            assert FILE in note
            assert LANE[2].sha in note
            assert 'task 103' in note
            assert '3 advances' in note
            assert L in note and FIRST_RED in note
            assert cls.name in note

    def test_a_direct_commit_cause_says_so_with_no_task(self):
        note = search_note([(found(cause=DIRECT, candidates=(LANE[0], DIRECT, LANE[2])), LeakClass.DIRECT_COMMIT)])

        assert DIRECT.sha in note
        assert 'direct commit' in note
        assert 'task 1' not in note

    def test_environment_says_it_fails_on_the_last_green_commit_now_and_names_no_landing(self):
        note = search_note([(found(left=CheckStatus.FAIL), LeakClass.ENVIRONMENT)])

        assert 'fails on the last green commit' in note
        assert 'environment or another repository' in note
        assert not any(sha in note for sha in SHAS[:2])
        assert 'task 10' not in note

    def test_unsettled_gives_the_range_its_size_and_the_reason_and_names_no_landing(self):
        note = search_note([(found(reason=UnsettledReason.TREE_INCONCLUSIVE), LeakClass.UNSETTLED)])

        assert f'{L}..{FIRST_RED}' in note
        assert '3 advances' in note
        assert 'TREE_INCONCLUSIVE' in note
        assert 'within that range' in note
        assert 'task 10' not in note

    def test_each_file_of_the_episode_has_its_paragraph(self):
        other = LandingSearch(
            episode_id='e1', file='pkg/tests/test_other.py', last_green_sha=L, first_red_sha=FIRST_RED,
            candidates=LANE, left_endpoint=CheckStatus.PASS, cause=None, runs=(),
            unsettled_reason=UnsettledReason.NOT_REPRODUCED,
        )

        note = search_note([(found(cause=LANE[0]), LeakClass.SCHEDULE), (other, LeakClass.UNSETTLED)])

        assert FILE in note and 'pkg/tests/test_other.py' in note
        assert 'NOT_REPRODUCED' in note


class TestComposeBrief:
    def test_it_holds_the_plain_brief_then_the_note_then_how_it_clears(self):
        entries = [entry(T), entry(U)]

        brief = compose_brief(entries, 'THE NOTE')

        plain = plain_brief(entries, None)
        assert brief.startswith(plain)
        assert brief.index('THE NOTE') > len(plain)
        assert T.test_id in brief and U.test_id in brief
        assert 'merge verify runs these tests and they pass' in brief
        assert 'a done task clears nothing' in brief.lower()

    def test_with_no_note_it_says_the_search_had_not_ended_and_gives_the_range(self):
        brief = compose_brief([entry()], None)

        assert 'had not ended' in brief
        assert f'{L}..{FIRST_RED}' in brief

    def test_with_no_note_and_no_last_green_the_range_starts_unknown(self):
        brief = compose_brief([entry(last_green=None)], None)

        assert f'unknown..{FIRST_RED}' in brief

    def test_it_never_asks_for_a_revert(self):
        for note in (None, search_note([(found(cause=LANE[1]), LeakClass.SCHEDULE)])):
            assert 'revert' not in compose_brief([entry()], note).lower()
