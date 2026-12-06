"""The deep reviewer's dispatch argv denies the uncalled built-ins and follows
config.strict_mcp_config (task 10451)."""

from __future__ import annotations

from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from _dispatch_argv import assert_uncalled_builtins_denied, claude_argv
from _orch_helpers import pydantic_spec, stamp_stock_routing_config
from _recording_event_store import _RecordingEventStore
from _review_checkpoint_root import review_scratch_root
from shared.cli_invoke import AgentResult

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.review_checkpoint import ReviewCheckpoint
from orchestrator.verify import VerifyResult

pytestmark = pytest.mark.medium


def _make_checkpoint(*, strict_mcp_config: bool, project_root: Path) -> ReviewCheckpoint:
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
    stamp_stock_routing_config(config)

    mcp = MagicMock()
    mcp.mcp_config_json.return_value = {'mcpServers': {}}

    checkpoint = ReviewCheckpoint(config, mcp=mcp, usage_gate=None)
    checkpoint.event_store = cast(EventStore, _RecordingEventStore())
    return checkpoint


@pytest.mark.asyncio
@pytest.mark.parametrize('strict', [True, False])
async def test_deep_reviewer_dispatch_argv(monkeypatch, strict):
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

    with review_scratch_root('review-dispatch-argv-') as project_root:
        await _make_checkpoint(strict_mcp_config=strict, project_root=project_root).run_focused()

    argv = claude_argv(mock_invoke.call_args.kwargs)
    assert_uncalled_builtins_denied(argv, 'deep_reviewer')
    assert ('--strict-mcp-config' in argv) is strict
