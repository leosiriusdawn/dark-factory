"""Driving plan-tools to an unrepairable refusal, and reading what the refusal journalled.

A row that refuses a plan-tools call end to end drives the REAL server through
``fastmcp.Client``, the only idiom that traverses its middleware (see
``test_plan_tools_markup_guard.py``'s module docstring). Every such row needs the
same four things, kept here so a change to the refusal idiom, the specimen id or
the journal's line shape is made once: the measured payload to refuse, the capture
of the refusal's payload, a clear stamp buffer around each test, and the reading
of a markup journal.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from _markup_corpus import corpus_specimen
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError

from orchestrator.mcp import plan_markup_stamp

#: The measured plan-tools unrepairable payload ``test_plan_tools_markup_guard``
#: pins as real.
UNREPAIRABLE_DECISION: str = corpus_specimen('toolu_01CX8okLpKgz5auenVYQzY23')['value']


@pytest.fixture(autouse=True)
def clear_pending_stamps():
    """plan-tools' stamp buffer is process-global; one row must not inflate the next.

    Autouse in every module that binds this name into its own namespace.
    """
    plan_markup_stamp.clear_pending()
    yield
    plan_markup_stamp.clear_pending()


async def refuse(server: FastMCP, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
    """Call *tool* on *server*, require the refusal, and return its decoded payload."""
    async with Client(server) as client:
        with pytest.raises(ToolError) as excinfo:
            await client.call_tool(tool, arguments)
    return json.loads(str(excinfo.value))


def journal_facts(path: Path) -> list[str]:
    """The ``fact`` of every line of the markup journal at *path*; none when it was never written."""
    if not path.exists():
        return []
    lines = path.read_text(encoding='utf-8').splitlines()
    return [json.loads(line)['fact'] for line in lines if line.strip()]
