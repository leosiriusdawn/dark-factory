"""The deep reviewer's dispatch argv denies the uncalled built-ins and follows
config.strict_mcp_config (task 10451), config.claude_md_in_system_prompt (task 10454)
and config.codex_auth (task 14423); it sends the escalation identity it is told
(task 9817)."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _dispatch_argv import assert_uncalled_builtins_denied, invoke_agent_argv
from _orch_helpers import pydantic_spec, stamp_stock_routing_config
from _recording_event_store import _RecordingEventStore
from _review_checkpoint_root import review_scratch_root
from escalation.models import IDENTITY_HEADER
from shared.cli_result import AgentResult

from orchestrator.agents.codex_login import CodexAuth
from orchestrator.config import OrchestratorConfig
from orchestrator.mcp_lifecycle import ESCALATION_IDENTITY_ENV, McpLifecycle
from orchestrator.review_checkpoint import ReviewCheckpoint
from orchestrator.verify import VerifyResult

pytestmark = pytest.mark.medium


def _make_checkpoint(
    *, strict_mcp_config: bool, project_root: Path,
    claude_md_in_system_prompt: list[str] | None = None,
    codex_auth: CodexAuth = CodexAuth.ANY,
) -> ReviewCheckpoint:
    config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    config.project_root = project_root
    config.review.reports_dir = Path('reports')
    config.models.deep_reviewer = 'opus'
    config.max_turns.deep_reviewer = 50
    config.budgets.deep_reviewer = 10.0
    config.effort.deep_reviewer = 'max'
    config.backends.deep_reviewer = 'claude'
    config.fused_memory.project_id = 'test-project'
    config.escalation.host = 'localhost'
    config.escalation.port = 9999
    config.strict_mcp_config = strict_mcp_config
    config.claude_md_in_system_prompt = claude_md_in_system_prompt or []
    config.codex_auth = codex_auth
    stamp_stock_routing_config(config)

    mcp = MagicMock()
    mcp.mcp_config_json.return_value = {'mcpServers': {}}

    checkpoint = ReviewCheckpoint(config, mcp=mcp, usage_gate=None)
    checkpoint.event_store = _RecordingEventStore()
    return checkpoint


def _patch_dispatch(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    mock_invoke = AsyncMock(return_value=AgentResult(
        success=True, output='', subtype='success',
        structured_output={'findings': [], 'summary': 'all good'},
    ))
    monkeypatch.setattr('orchestrator.review_checkpoint.invoke_with_cap_retry', mock_invoke)
    monkeypatch.setattr(
        'orchestrator.review_checkpoint.run_full_verification',
        AsyncMock(return_value=VerifyResult(
            passed=True, summary='OK', test_output='', lint_output='', type_output='',
        )),
    )
    return mock_invoke


@pytest.mark.asyncio
@pytest.mark.parametrize('strict', [True, False])
async def test_deep_reviewer_dispatch_argv(monkeypatch, strict):
    mock_invoke = _patch_dispatch(monkeypatch)

    with review_scratch_root('review-dispatch-argv-') as project_root:
        await _make_checkpoint(strict_mcp_config=strict, project_root=project_root).run_focused()

    argv = await invoke_agent_argv(mock_invoke.call_args.kwargs)
    assert_uncalled_builtins_denied(argv, 'deep_reviewer')
    assert ('--strict-mcp-config' in argv) is strict


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('listed', 'expected'), [(['deep_reviewer'], True), ([], False)], ids=['on', 'off'],
)
async def test_deep_reviewer_dispatch_forwards_the_claude_md_switch(monkeypatch, listed, expected):
    mock_invoke = _patch_dispatch(monkeypatch)

    with review_scratch_root('review-dispatch-argv-') as project_root:
        await _make_checkpoint(
            strict_mcp_config=False, project_root=project_root,
            claude_md_in_system_prompt=listed,
        ).run_focused()

    assert mock_invoke.call_args.kwargs['claude_md_in_system_prompt'] is expected


@pytest.mark.asyncio
@pytest.mark.parametrize('codex_auth', list(CodexAuth), ids=[auth.value for auth in CodexAuth])
async def test_deep_reviewer_dispatch_forwards_the_configs_codex_auth(monkeypatch, codex_auth):
    mock_invoke = _patch_dispatch(monkeypatch)

    with review_scratch_root('review-dispatch-argv-') as project_root:
        await _make_checkpoint(
            strict_mcp_config=False, project_root=project_root, codex_auth=codex_auth,
        ).run_focused()

    assert mock_invoke.call_args.kwargs['codex_auth'] is codex_auth


@pytest.mark.asyncio
async def test_deep_reviewer_sends_the_identity_it_is_told(monkeypatch):
    """The deep reviewer's escalation entry and env carry the agent id its
    prompt tells it (task 9817, rows 26/26a)."""
    mock_invoke = _patch_dispatch(monkeypatch)

    with review_scratch_root('review-dispatch-argv-') as project_root:
        checkpoint = _make_checkpoint(strict_mcp_config=False, project_root=project_root)
        checkpoint.config.fused_memory.url = 'http://localhost:8002'
        checkpoint.mcp = McpLifecycle(checkpoint.config)
        report = await checkpoint.run_focused()

    agent_id = f'claude-review-{report.review_id}'
    kwargs = mock_invoke.call_args.kwargs
    assert kwargs['mcp_config']['mcpServers']['escalation']['headers'] == {IDENTITY_HEADER: agent_id}
    assert kwargs['env_overrides'] == {ESCALATION_IDENTITY_ENV: agent_id}
    assert f'- **agent_id:** `{agent_id}`' in kwargs['prompt']
