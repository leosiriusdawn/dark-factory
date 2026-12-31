"""The main probe's typed answer (orchestrator/src/orchestrator/main_probe_answer.py).

A sha is carried exactly when the answer is PREEXISTING, and only DROPPED is not an answer
(review:12427:62f66a42cf8f: a dropped probe must not settle would-leaks).
"""
from __future__ import annotations

import pytest

from orchestrator.main_probe_answer import MainProbeAnswer, MainProbeVerdict


@pytest.mark.parametrize(
    ('answer', 'main_sha'),
    [
        pytest.param(MainProbeAnswer.PREEXISTING, '', id='preexisting without a sha'),
        pytest.param(MainProbeAnswer.NOT_MAIN, 'abc', id='not main with a sha'),
        pytest.param(MainProbeAnswer.DROPPED, 'abc', id='dropped with a sha'),
    ],
)
def test_a_sha_is_carried_exactly_when_preexisting(answer: MainProbeAnswer, main_sha: str) -> None:
    with pytest.raises(ValueError, match='exactly when'):
        MainProbeVerdict(answer, main_sha)


@pytest.mark.parametrize(
    ('verdict', 'pair'),
    [
        pytest.param(MainProbeVerdict(MainProbeAnswer.PREEXISTING, 'abc'), (True, 'abc'), id='preexisting'),
        pytest.param(MainProbeVerdict(MainProbeAnswer.NOT_MAIN), (False, ''), id='not main'),
        pytest.param(MainProbeVerdict(MainProbeAnswer.DROPPED), (False, ''), id='dropped'),
    ],
)
def test_as_pair_keeps_the_bool_sha_contract(verdict: MainProbeVerdict, pair: tuple[bool, str]) -> None:
    assert verdict.as_pair() == pair


@pytest.mark.parametrize(
    ('verdict', 'answered'),
    [
        pytest.param(MainProbeVerdict(MainProbeAnswer.PREEXISTING, 'abc'), True, id='preexisting'),
        pytest.param(MainProbeVerdict(MainProbeAnswer.NOT_MAIN), True, id='not main'),
        pytest.param(MainProbeVerdict(MainProbeAnswer.DROPPED), False, id='dropped'),
    ],
)
def test_only_a_dropped_probe_is_unanswered(verdict: MainProbeVerdict, answered: bool) -> None:
    assert verdict.answered is answered


class TestFailedTwiceOnMain:
    """What main failed twice rides only a PREEXISTING answer (tasks 15254, 15275)."""

    def test_a_preexisting_verdict_keeps_the_ids(self) -> None:
        verdict = MainProbeVerdict(MainProbeAnswer.PREEXISTING, 'abc', failed_twice_on_main=frozenset({'t::x'}))

        assert verdict.failed_twice_on_main == frozenset({'t::x'})

    def test_the_ids_default_to_none(self) -> None:
        assert MainProbeVerdict(MainProbeAnswer.PREEXISTING, 'abc').failed_twice_on_main == frozenset()

    @pytest.mark.parametrize('answer', [MainProbeAnswer.NOT_MAIN, MainProbeAnswer.DROPPED])
    def test_ids_on_any_other_answer_are_refused(self, answer: MainProbeAnswer) -> None:
        with pytest.raises(ValueError, match=rf'only when it is preexisting.*{answer.value}.*t::x'):
            MainProbeVerdict(answer, failed_twice_on_main=frozenset({'t::x'}))


class TestFailsOnlyAlone:
    """Main's whole-suite run passed the named tests, and each failed twice by itself (task 4585)."""

    def test_it_defaults_to_false(self) -> None:
        verdict = MainProbeVerdict(MainProbeAnswer.PREEXISTING, 'abc', failed_twice_on_main=frozenset({'t::x'}))

        assert verdict.fails_only_alone is False

    def test_it_is_refused_without_the_tests_it_speaks_of(self) -> None:
        with pytest.raises(ValueError, match=r'failed_twice_on_main.*preexisting.*abc'):
            MainProbeVerdict(MainProbeAnswer.PREEXISTING, 'abc', fails_only_alone=True)
