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
