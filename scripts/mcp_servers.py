"""The client side scripts/ jobs use to find and call the fleet's MCP servers.

Where the escalation and fused-memory servers are, how to call one of their
tools, and how a store call's failure becomes one exception. It imports only
shared and dashboard, so every script can import it and none is imported back.
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Final

from dashboard.config import DEFAULT_FUSED_MEMORY_URLS, DashboardConfig

__all__ = [
    'FUSED_MEMORY_URL_ENV',
    'EscalationUnconfigured',
    'add_fused_memory_url_argument',
    'escalation_url',
    'fused_memory_url',
]

FUSED_MEMORY_URL_ENV: Final = 'FUSED_MEMORY_MCP_URL'


# ---------------------------------------------------------------------------
# Where the servers are.


def fused_memory_url(env: Mapping[str, str] = os.environ, *, override: str | None = None) -> str:
    """The fused-memory base URL: *override*, else ``$FUSED_MEMORY_MCP_URL``, else the dashboard default."""
    return override or env.get(FUSED_MEMORY_URL_ENV, DEFAULT_FUSED_MEMORY_URLS[0])


def add_fused_memory_url_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        '--fused-memory-url',
        default=None,
        help=f'fused-memory base URL (default: ${FUSED_MEMORY_URL_ENV} or {DEFAULT_FUSED_MEMORY_URLS[0]})',
    )


class EscalationUnconfigured(LookupError):
    """The project's orchestrator config names no escalation server."""


def escalation_url(project_root: Path) -> str:
    """The escalation server's MCP URL from *project_root*'s orchestrator config."""
    config = DashboardConfig(project_root=project_root)
    url = config.escalation_urls.get(config.project_root.name)
    if url is None:
        raise EscalationUnconfigured(f'{config.project_root} configures no escalation server (escalation.port)')
    return url
