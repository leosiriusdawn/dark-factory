"""Unit tests for build_completion_judge_prompt (ζ).

Scoped to the prompt builder — no MCP, no workflow. Patches
``BriefingAssembler._get_memory_context`` so the tests don't hit the
fused-memory HTTP endpoint.
"""

from __future__ import annotations

import re
from pathlib import Path
from unittest.mock import patch

import pytest
from _iteration_log_fixtures import write_raw_lines

from orchestrator.agents.briefing import (
    COMPLETION_JUDGE_SCHEMA,
    BriefingAssembler,
    CompletionJudgeVerdict,
)
from orchestrator.artifacts import (
    AgentAuthored,
    DebuggerAttempt,
    ImplementerIteration,
    IterationEntry,
    TaskArtifacts,
)
from orchestrator.config import GitConfig, OrchestratorConfig


@pytest.fixture
def briefing(tmp_path: Path) -> BriefingAssembler:
    config = OrchestratorConfig(
        project_root=tmp_path,
        git=GitConfig(
            main_branch='main',
            branch_prefix='task/',
            remote='origin',
            worktree_dir='.worktrees',
        ),
    )
    return BriefingAssembler(config)


@pytest.fixture
def plan() -> dict:
    return {
        'task_id': 'df_task_42',
        'title': 'Add widget',
        'analysis': 'Simple widget addition via TDD.',
        'prerequisites': [],
        'steps': [
            {'id': 'step-1', 'type': 'test', 'description': 'Write failing widget test', 'status': 'pending'},
            {'id': 'step-2', 'type': 'impl', 'description': 'Implement widget', 'status': 'pending'},
        ],
    }


@pytest.fixture
def small_diff() -> str:
    return (
        'diff --git a/widget.py b/widget.py\n'
        'index 0000000..1111111 100644\n'
        '--- a/widget.py\n'
        '+++ b/widget.py\n'
        '@@ -0,0 +1,3 @@\n'
        '+def widget():\n'
        '+    return 42\n'
    )


@pytest.mark.asyncio
class TestBuildCompletionJudgePrompt:
    async def test_includes_plan(self, briefing, plan, small_diff):
        with patch.object(
            BriefingAssembler, '_get_memory_context', return_value='# Context\n\n_stub_',
        ):
            prompt = await briefing.build_completion_judge_prompt(
                plan=plan,
                iteration_log=[],
                diff=small_diff,
                task_id='df_task_42',
            )

        assert '# Plan' in prompt
        assert '# Code Diff' in prompt
        assert 'step-1' in prompt
        assert 'step-2' in prompt
        assert 'Follow the safety rules' in prompt
        # Should include the diff body
        assert 'def widget()' in prompt

    async def test_truncates_large_diff(self, briefing, plan):
        # 60k characters — above the 50k cap
        huge_diff = 'x' * 60000
        with patch.object(
            BriefingAssembler, '_get_memory_context', return_value='# Context\n\n_stub_',
        ):
            prompt = await briefing.build_completion_judge_prompt(
                plan=plan,
                iteration_log=[],
                diff=huge_diff,
                task_id='df_task_42',
            )

        assert '[diff truncated]' in prompt

    async def test_recent_iterations_capped_at_5(self, briefing, plan, small_diff):
        iteration_log: list[IterationEntry] = [
            ImplementerIteration(iteration=i, steps_completed=(f'step-{i}',), summary=f'iter {i} work')
            for i in range(1, 11)
        ]
        # Agent-written lines inside the window do not use up the cap of 5.
        iteration_log[7:7] = [AgentAuthored(raw={'summary': 'agent a'})]
        iteration_log[9:9] = [AgentAuthored(raw={'summary': 'agent b'})]
        with patch.object(
            BriefingAssembler, '_get_memory_context', return_value='# Context\n\n_stub_',
        ):
            prompt = await briefing.build_completion_judge_prompt(
                plan=plan,
                iteration_log=iteration_log,
                diff=small_diff,
                task_id='df_task_42',
            )

        # Only the last 5 orchestrator entries (iterations 6..10) should appear
        assert 'iter 10 work' in prompt
        assert 'iter 6 work' in prompt
        assert 'agent a' not in prompt
        assert 'agent b' not in prompt
        # The earlier ones must not be present
        assert 'iter 1 work' not in prompt
        assert 'iter 5 work' not in prompt

    async def test_empty_iteration_log_omits_section(self, briefing, plan, small_diff):
        with patch.object(
            BriefingAssembler, '_get_memory_context', return_value='# Context\n\n_stub_',
        ):
            prompt = await briefing.build_completion_judge_prompt(
                plan=plan,
                iteration_log=[],
                diff=small_diff,
                task_id='df_task_42',
            )

        assert '## Recent Iterations' not in prompt


# --- The judge reads orchestrator entries only (task 9178, row 8b) -------------

_AGENT_MARKER = 'AGENT-HAND-APPENDED-7f3c91'


async def _recent_iterations_section(
    briefing: BriefingAssembler, plan: dict, diff: str, entries: list[IterationEntry],
) -> str:
    """The judge prompt's ``## Recent Iterations`` section for *entries*."""
    with patch.object(BriefingAssembler, '_get_memory_context', return_value='# Context\n\n_stub_'):
        prompt = await briefing.build_completion_judge_prompt(
            plan=plan, iteration_log=entries, diff=diff, task_id='df_task_42',
        )
    assert '## Recent Iterations' in prompt
    return prompt.split('## Recent Iterations', 1)[1].split('# Code Diff', 1)[0]


@pytest.mark.asyncio
class TestJudgePromptReadsOrchestratorEntriesOnly:
    async def test_agent_line_is_excluded_and_counted(self, tmp_path, briefing, plan, small_diff):
        worktree = tmp_path / 'worktree'
        worktree.mkdir()
        artifacts = TaskArtifacts(worktree)
        artifacts.init('df_task_42', 'Add widget', 'd')
        write_raw_lines(
            artifacts,
            {'iteration': 1, 'agent': 'implementer', 'steps_completed': ['step-1'],
             'committed': True, 'summary': 'orchestrator round one', 'source': 'orchestrator'},
            {'iteration': 2, 'agent': 'implementer', 'steps_completed': ['step-1'],
             'committed': True, 'summary': _AGENT_MARKER},
            {'iteration': 2, 'agent': 'orchestrator', 'event': 'rebase', 'old_base': 'a' * 40,
             'new_base': 'b' * 40, 'files_changed_on_main': [], 'distance_commits': 1,
             'cohort': 'continuous', 'source': 'orchestrator', 'summary': 'orchestrator rebase'},
        )
        entries, _ = artifacts.read_iteration_entries()

        section = await _recent_iterations_section(briefing, plan, small_diff, entries)

        assert _AGENT_MARKER not in section
        assert 'orchestrator round one' in section
        assert 'orchestrator rebase' in section
        assert re.search(r'\b1 agent-written\b.*\bexcluded\b', section)

    async def test_only_agent_lines_renders_count_and_no_entry_lines(self, briefing, plan, small_diff):
        entries: list[IterationEntry] = [
            AgentAuthored(raw={'summary': _AGENT_MARKER}), AgentAuthored(raw=['x']),
        ]

        section = await _recent_iterations_section(briefing, plan, small_diff, entries)

        assert _AGENT_MARKER not in section
        assert re.search(r'\b2 agent-written\b.*\bexcluded\b', section)
        assert not [line for line in section.splitlines() if line.startswith('- ')]

    async def test_no_agent_lines_no_exclusion_sentence(self, briefing, plan, small_diff):
        entries: list[IterationEntry] = [
            ImplementerIteration(iteration=1, steps_completed=('s',), summary='round one'),
        ]

        section = await _recent_iterations_section(briefing, plan, small_diff, entries)

        assert 'round one' in section
        assert 'agent-written' not in section
        assert 'excluded' not in section

    async def test_debugger_renders_its_verify_attempt(self, briefing, plan, small_diff):
        entries: list[IterationEntry] = [DebuggerAttempt(
            verify_attempt=3, commit='c' * 40, committed=True, dirty=False, summary='Debug fix for: lint',
        )]

        section = await _recent_iterations_section(briefing, plan, small_diff, entries)

        assert 'verify attempt 3' in section
        assert 'Debug fix for: lint' in section


class TestCompletionJudgeSchema:
    """Sanity checks on the shared schema constant + dataclass alignment."""

    def test_schema_required_fields_match_dataclass(self):
        # All four dataclass fields must appear in schema.required
        required = set(COMPLETION_JUDGE_SCHEMA['required'])
        assert required == {
            'complete', 'reasoning', 'uncovered_plan_steps', 'substantive_work',
        }

    def test_dataclass_accepts_full_verdict(self):
        v = CompletionJudgeVerdict(
            complete=True,
            reasoning='diff covers all steps',
            uncovered_plan_steps=[],
            substantive_work=True,
        )
        assert v.complete is True
        assert v.substantive_work is True
