"""The one blinded pairwise judge (evals/judge.py): its case, prompt, seats and answer.

Each seat is built with a recording ``invoke`` that answers with
``_eval_refusal.answered`` or ``refused_agent_result``; no real CLI runs.
"""

from __future__ import annotations

import subprocess
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
from _eval_refusal import answered, refused_agent_result
from shared.cli_invoke import AgentResult, SubprocessResult, no_mcp_servers_config

from orchestrator.evals import judge
from orchestrator.evals.configs import CODEX_SOL_MODEL
from orchestrator.evals.judge import (
    JUDGE_SCHEMA,
    ClaudeJudge,
    CodexJudge,
    JudgeBrief,
    PairwiseAnswer,
    PairwiseCase,
    pairwise_prompt,
    run_judge,
    strip_metadata,
)
from orchestrator.evals.measurement import MeasurementStage, Scored, Unmeasured, UnmeasuredCause

pytestmark = pytest.mark.medium

BRIEF = JudgeBrief(system_prompt='SYSTEM-PROMPT', criteria='CLOSING-CRITERIA')
CASE = PairwiseCase('TASK-NAME', 'TASK-DESCRIPTION', '+DIFF-OF-A', '+DIFF-OF-B', plan='PLAN-TEXT')
_A_HEADING = "## Agent A's implementation"
_B_HEADING = "## Agent B's implementation"


def _recording_invoke(*results: AgentResult) -> tuple[Callable[..., Awaitable[AgentResult]], list[dict[str, Any]]]:
    calls: list[dict[str, Any]] = []
    answers = list(results)

    async def invoke(**kwargs: Any) -> AgentResult:
        calls.append(kwargs)
        return answers.pop(0)

    return invoke, calls


class _RecordingRunner:
    def __init__(self) -> None:
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def __call__(self, cmd, cwd, env, **kwargs: Any) -> SubprocessResult:
        self.calls.append(((cmd, cwd, env), kwargs))
        return SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)


def _sections(prompt: str) -> tuple[str, str]:
    after_a = prompt.split(_A_HEADING, 1)[1]
    section_a, section_b = after_a.split(_B_HEADING, 1)
    return section_a, section_b


def test_pairwise_prompt_shows_the_task_the_plan_and_both_diffs_under_a_and_b():
    prompt = pairwise_prompt(CASE, BRIEF)

    for text in ('TASK-NAME', 'TASK-DESCRIPTION', 'PLAN-TEXT', 'CLOSING-CRITERIA'):
        assert text in prompt
    section_a, section_b = _sections(prompt)
    assert '+DIFF-OF-A' in section_a and '+DIFF-OF-B' not in section_a
    assert '+DIFF-OF-B' in section_b

    without_plan = pairwise_prompt(PairwiseCase('TASK-NAME', 'TASK-DESCRIPTION', '+x', '+y'), BRIEF)
    assert 'PLAN-TEXT' not in without_plan
    assert '## The plan' not in without_plan


def test_pairwise_case_swapped_exchanges_only_the_diffs():
    swapped = CASE.swapped()

    assert (swapped.diff_a, swapped.diff_b) == (CASE.diff_b, CASE.diff_a)
    assert (swapped.task_name, swapped.task_description, swapped.plan) == (
        CASE.task_name, CASE.task_description, CASE.plan,
    )
    assert swapped.swapped() == CASE


def test_strip_metadata_redacts_given_names_case_insensitively_longest_first():
    cleaned = strip_metadata('uses GLM-5.3-endpoint and glm-5.3', names=('glm-5.3', 'glm-5.3-endpoint'))

    assert 'glm' not in cleaned.lower()
    assert 'endpoint' not in cleaned
    assert cleaned == 'uses [name] and [name]'

    generic = strip_metadata('opus wrote it, claude too, gpt-6.2-sol at 2026-12-15T10:00:00')
    for family in ('opus', 'claude', 'gpt-6.2-sol'):
        assert family not in generic.lower()
    assert '[timestamp]' in generic
    assert strip_metadata('plain text', names=('', '  ')) == 'plain text'


@pytest.mark.asyncio
async def test_claude_judge_dispatches_opus_with_no_tools_no_mcp_and_the_schema():
    invoke, calls = _recording_invoke(answered({'winner': 'B', 'confidence': 0.7, 'reasoning': 'r'}))

    outcome = await ClaudeJudge(model='opus', effort='xhigh', invoke=invoke).answer(
        'PROMPT', 'SYSTEM', label='a pairwise judgement',
    )

    (call,) = calls
    assert (call['backend'], call['model'], call['effort'], call['cwd']) == ('claude', 'opus', 'xhigh', Path('/tmp'))
    assert (call['prompt'], call['system_prompt']) == ('PROMPT', 'SYSTEM')
    assert call['output_schema'] == JUDGE_SCHEMA
    assert call['strict_mcp_config'] is True
    assert call['mcp_config'] == no_mcp_servers_config()
    assert call['setting_sources'] == []
    assert {'Bash', 'Read', 'Glob', 'Grep', 'Edit', 'Write', 'WebFetch', 'WebSearch', 'Task', 'Agent'} <= set(
        call['disallowed_tools'],
    )
    assert outcome == Scored(PairwiseAnswer('B', 0.7, 'r'), cost_usd=0.0)


@pytest.mark.asyncio
async def test_codex_judge_runs_sol_on_the_chatgpt_login_in_an_empty_repo():
    inner = _RecordingRunner()
    seen: list[tuple[bool, int]] = []
    prose = AgentResult(
        success=True, structured_output=None, output='{"winner": "tie", "confidence": 0.4, "reasoning": "same"}',
        cost_usd=0.0, duration_ms=1, turns=1,
    )
    invoke, calls = _recording_invoke(prose)

    async def observing_invoke(**kwargs: Any) -> AgentResult:
        cwd = Path(kwargs['cwd'])
        head = subprocess.run(['git', '-C', str(cwd), 'rev-parse', '--verify', 'HEAD'], capture_output=True, check=False)
        seen.append(((cwd / '.git').is_dir(), head.returncode))
        return await invoke(**kwargs)

    outcome = await CodexJudge(
        model=CODEX_SOL_MODEL, effort='xhigh', invoke=observing_invoke, cli_runner=inner,
    ).answer('PROMPT', 'SYSTEM', label='a pairwise judgement')

    (call,) = calls
    assert (call['backend'], call['model'], call['effort']) == ('codex', 'gpt-6.2-sol', 'xhigh')
    ((is_repo, head_rc),) = seen
    assert is_repo and head_rc != 0
    assert not Path(call['cwd']).exists()
    await call['runner'](
        ['codex'], Path('/x'), {'OPENAI_API_KEY': 'k1', 'CODEX_API_KEY': 'k2', 'CODEX_ACCESS_TOKEN': 'k3', 'KEEP': '1'},
        backend='codex', model='m',
    )
    ((_cmd, _cwd, env), _kwargs) = inner.calls[0]
    assert env == {'KEEP': '1'}
    assert outcome == Scored(PairwiseAnswer('tie', 0.4, 'same'), cost_usd=0.0)


@pytest.mark.asyncio
async def test_a_codex_seat_whose_empty_repo_cannot_be_made_is_unmeasured_at_the_pairwise_stage(tmp_path, monkeypatch):
    """A failing ``git init`` costs only this verdict: the pair stays resumable and the other seat's survives."""
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    failing_git = bin_dir / 'git'
    failing_git.write_text('#!/bin/sh\necho "git: refused" >&2\nexit 1\n')
    failing_git.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}:/usr/bin:/bin')
    invoke, calls = _recording_invoke(answered({'winner': 'A', 'confidence': 0.5, 'reasoning': 'r'}))

    outcome = await CodexJudge(model=CODEX_SOL_MODEL, effort='xhigh', invoke=invoke, cli_runner=_RecordingRunner()).answer(
        'PROMPT', 'SYSTEM', label='a pairwise judgement',
    )

    assert calls == []
    assert isinstance(outcome, Unmeasured)
    assert (outcome.stage, outcome.cause) == (MeasurementStage.PAIRWISE_JUDGE, UnmeasuredCause.HARNESS_ERROR)
    assert 'git init' in outcome.reason
    assert outcome.cost_usd == 0.0


def _claude_seat(invoke: Callable[..., Awaitable[AgentResult]]) -> ClaudeJudge:
    return ClaudeJudge(model='opus', effort='xhigh', invoke=invoke)


def _codex_seat(invoke: Callable[..., Awaitable[AgentResult]]) -> CodexJudge:
    return CodexJudge(model=CODEX_SOL_MODEL, effort='xhigh', invoke=invoke, cli_runner=_RecordingRunner())


@pytest.mark.asyncio
@pytest.mark.parametrize('seat', [_claude_seat, _codex_seat], ids=['claude', 'codex'])
@pytest.mark.parametrize(
    'result',
    [refused_agent_result(), answered({'winner': 'C', 'confidence': 0.5, 'reasoning': 'r'})],
    ids=['refused', 'off-vocabulary-winner'],
)
async def test_a_refused_or_unparseable_judge_answer_is_unmeasured_at_the_pairwise_stage(seat, result):
    invoke, _calls = _recording_invoke(result)

    outcome = await seat(invoke).answer('PROMPT', 'SYSTEM', label='a pairwise judgement')

    assert isinstance(outcome, Unmeasured)
    assert outcome.stage is MeasurementStage.PAIRWISE_JUDGE


@pytest.mark.asyncio
async def test_run_judge_still_reports_the_winner_in_config_terms(monkeypatch):
    invoke, calls = _recording_invoke(answered({'winner': 'A', 'confidence': 0.6, 'reasoning': 'r'}))
    monkeypatch.setattr('orchestrator.evals.judge.invoke_agent', invoke)
    monkeypatch.setattr(judge.random, 'random', lambda: 0.9)

    verdict = await run_judge(
        {'diff': '+a', 'config_name': 'X'}, {'diff': '+b', 'config_name': 'Y'},
        {'id': 't', 'name': 't', 'pre_task_commit': 'BASE'},
    )

    section_a, _section_b = _sections(calls[0]['prompt'])
    assert '+b' in section_a
    assert (verdict.config_a, verdict.config_b) == ('X', 'Y')
    assert verdict.winner == 'B'
    assert verdict.unmeasured is None
