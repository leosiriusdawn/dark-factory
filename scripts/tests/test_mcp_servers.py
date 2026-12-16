"""scripts/mcp_servers.py: finding and calling the fleet's escalation and fused-memory MCP servers.

URL resolution reads explicit env mappings and tmp_path projects, never the live environment.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import mcp_servers
import pytest
from dashboard.config import DEFAULT_FUSED_MEMORY_URLS

# ---------------------------------------------------------------------------
# Where the servers are.


def test_an_override_wins_over_the_environment() -> None:
    env = {mcp_servers.FUSED_MEMORY_URL_ENV: 'http://x:1'}

    assert mcp_servers.fused_memory_url(env, override='http://y:2') == 'http://y:2'


def test_the_environment_wins_over_the_default() -> None:
    assert mcp_servers.fused_memory_url({'FUSED_MEMORY_MCP_URL': 'http://x:1'}) == 'http://x:1'


def test_with_neither_the_url_is_the_dashboard_default() -> None:
    assert mcp_servers.fused_memory_url({}) == DEFAULT_FUSED_MEMORY_URLS[0]


def test_the_fused_memory_url_argument_parses_into_args() -> None:
    parser = argparse.ArgumentParser()
    mcp_servers.add_fused_memory_url_argument(parser)

    assert parser.parse_args(['--fused-memory-url', 'http://x:1']).fused_memory_url == 'http://x:1'
    assert parser.parse_args([]).fused_memory_url is None


def test_the_escalation_url_is_the_projects_configured_port(tmp_path: Path) -> None:
    root = tmp_path / 'proj'
    root.mkdir()
    (root / 'dark-factory-orchestrator.yaml').write_text('escalation:\n  port: 8102\n', encoding='utf-8')

    assert mcp_servers.escalation_url(root) == 'http://127.0.0.1:8102/mcp'


def test_a_project_with_no_escalation_config_is_unconfigured(tmp_path: Path) -> None:
    with pytest.raises(mcp_servers.EscalationUnconfigured) as excinfo:
        mcp_servers.escalation_url(tmp_path)

    assert str(tmp_path) in str(excinfo.value)
    assert 'escalation.port' in str(excinfo.value)
