"""The markup sink loads the escalation filing door only once a record needs it.

plan-tools and verdict-tools are per-agent stdio MCP servers, and an import
stall past ``MCP_TIMEOUT`` drops the server (tasks 1775 / 1776 / 2942). So
``orchestrator.mcp.markup_sink`` imports no escalation module at import time,
and neither server loads ``escalation.filing`` or ``escalation.queue`` before
its first leaked call opens the channel.

Each check runs a fresh interpreter, because this pytest process has already
imported most of the workspace.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from _orch_helpers import sanitized_probe_env
from df_pytest_child_env import workspace_child_env
from shared.testing_own_time import run_on_own_time

pytestmark = pytest.mark.medium

_REPORT_SENTINEL = 'MARKUP-SINK-PROBE: '
#: One interpreter importing plan-tools, the heaviest module probed.
_PROBE_OWN_TIME_BUDGET_SECS = 120.0

#: The child runs *body*, which binds ``answer``, then reports it with every
#: module it has loaded.
_PROBE = """\
import json, sys
{body}
print({sentinel!r} + json.dumps({{'answer': answer, 'modules': sorted(sys.modules)}}))
"""


def _probe(body: str, cwd: Path) -> tuple[object, frozenset[str]]:
    result = run_on_own_time(
        [sys.executable, '-c', _PROBE.format(body=body, sentinel=_REPORT_SENTINEL)],
        budget=_PROBE_OWN_TIME_BUDGET_SECS,
        cwd=cwd,
        env=workspace_child_env(sanitized_probe_env()),
    )
    assert result.returncode == 0, result.stderr
    reports = [
        line.removeprefix(_REPORT_SENTINEL)
        for line in result.stdout.splitlines()
        if line.startswith(_REPORT_SENTINEL)
    ]
    if not reports:
        raise AssertionError(
            f'the probe printed no report:\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}'
        )
    report = json.loads(reports[-1])
    return report['answer'], frozenset(report['modules'])


def _escalation_modules(modules: frozenset[str]) -> list[str]:
    return sorted(name for name in modules if name == 'escalation' or name.startswith('escalation.'))


def test_importing_the_sink_loads_no_escalation_module(tmp_path: Path):
    _, modules = _probe('import orchestrator.mcp.markup_sink\nanswer = None', tmp_path)

    assert 'orchestrator.mcp.markup_sink' in modules
    assert _escalation_modules(modules) == []


@pytest.mark.parametrize('server', ['orchestrator.mcp.plan_tools', 'orchestrator.mcp.verdict_tools'])
def test_importing_a_server_loads_neither_the_filing_door_nor_the_queue(
    tmp_path: Path, server: str,
):
    _, modules = _probe(f'import {server}\nanswer = None', tmp_path)

    assert server in modules
    assert 'escalation.filing' not in modules
    assert 'escalation.queue' not in modules


def test_opening_the_channel_loads_the_filing_door_and_answers_a_filer(tmp_path: Path):
    """Positive control: the probe can see the door once the channel opens."""
    body = '\n'.join([
        'from pathlib import Path',
        'from orchestrator.mcp import markup_sink',
        f'channel = markup_sink.open_escalation_channel(Path({str(tmp_path / "root")!r}))',
        "loaded_before_check = 'escalation.filing' in sys.modules",
        'from escalation.filing import EscalationFiler',
        "answer = {'is_filer': isinstance(channel, EscalationFiler), 'loaded': loaded_before_check}",
    ])

    answer, _ = _probe(body, tmp_path)

    assert answer == {'is_filer': True, 'loaded': True}
