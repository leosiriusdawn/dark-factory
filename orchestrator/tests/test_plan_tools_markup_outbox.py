"""A sandboxed plan-tools spools its escalation records, and the orchestrator files them.

The OS sandbox keeps the main checkout's ``data/escalations`` read-only, so the
orchestrator launches a sandboxed role's plan-tools with ``--markup-outbox``:
its escalation sink spools to ``<task_root>/markup_outbox/plan-tools/`` and
``plan_tools.deliver_markup_outbox`` files that outbox into the queue after the
invocation (task 7927). The fact journal stays direct in both modes.

These rows drive the REAL server through ``fastmcp.Client``, the only idiom
that traverses its middleware (see ``test_plan_tools_markup_guard.py``'s module
docstring), over a real main checkout and linked lane.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import _plan_markup_fixtures
import pytest
from _git_checkouts import main_checkout_with_lane
from _markup_corpus import corpus_specimen
from _markup_helpers import INVOKE_CLOSER, closer, param_opener
from _markup_sink_rig import seed_plan
from escalation.queue import EscalationQueue
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from shared.mcp_markup_middleware import FACT_MARKUP_DETECTED
from shared.project_layout import escalation_queue_dir

from orchestrator.artifacts import MARKUP_OUTBOX, TaskArtifacts
from orchestrator.mcp import (
    markup_journal,
    markup_outbox,
    markup_sink,
    plan_markup_stamp,
    plan_tools,
)
from orchestrator.mcp.markup_sink import MarkupChannels

pytestmark = pytest.mark.medium

#: pytest finds a fixture by its name in the requesting module's namespace.
isolate_the_refusal_memo = _plan_markup_fixtures.isolate_the_refusal_memo

SUBJECT = '7927'

#: The measured plan-tools unrepairable payload ``test_plan_tools_markup_guard``
#: pins as real.
UNREPAIRABLE_DECISION: str = corpus_specimen('toolu_01CX8okLpKgz5auenVYQzY23')['value']

#: ``observed`` closed by its own tag, then swallowing a parameter
#: record_step_deviation does not declare, so no repair can recover it.
UNREPAIRABLE_OBSERVED = (
    'The census rows live in tests/census, not in the scanner.'
    + closer('observed') + '\n'
    + param_opener('severity') + 'high' + closer('parameter') + '\n'
    + INVOKE_CLOSER
)


@pytest.fixture(autouse=True)
def _clear_pending_stamps():
    """plan-tools' stamp buffer is process-global; one row must not inflate the next."""
    plan_markup_stamp.clear_pending()
    yield
    plan_markup_stamp.clear_pending()


class Lane:
    """A main checkout, one linked lane of it, and that lane's two artifact roots."""

    def __init__(self, tmp_path: Path) -> None:
        checkout, self.worktree = main_checkout_with_lane(tmp_path)
        self.checkout = checkout.resolve()
        self.lane_root = self.worktree.parent / '.task-meta' / self.worktree.name
        self.task_root = self.worktree.parent / '.task-meta' / 'task-1'
        self.lane_root.mkdir(parents=True)
        self.task_root.mkdir(parents=True)
        self.artifacts = TaskArtifacts(self.worktree, self.lane_root, self.task_root)
        seed_plan(self.artifacts, SUBJECT)

    @property
    def outbox_dir(self) -> Path:
        return self.artifacts.artifact_path(MARKUP_OUTBOX) / 'plan-tools'

    def root_args(self) -> list[str]:
        return [
            '--worktree', str(self.worktree),
            '--meta-root', str(self.lane_root),
            '--task-root', str(self.task_root),
        ]

    def journal_facts(self) -> list[str]:
        path = markup_journal.journal_path(self.checkout, 'plan-tools')
        if not path.exists():
            return []
        lines = path.read_text(encoding='utf-8').splitlines()
        return [json.loads(line)['fact'] for line in lines if line.strip()]

    def pending_residue(self) -> list[Any]:
        queue = EscalationQueue(escalation_queue_dir(self.checkout))
        return queue.get_by_task(plan_tools.MARKUP_SINK_SPEC.residue_anchor_task_id, status='pending')


@pytest.fixture
def lane(tmp_path: Path) -> Lane:
    return Lane(tmp_path)


async def refuse(server: FastMCP, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
    async with Client(server) as client:
        with pytest.raises(ToolError) as excinfo:
            await client.call_tool(tool, arguments)
    return json.loads(str(excinfo.value))


async def refuse_a_decision(server: FastMCP) -> dict[str, Any]:
    return await refuse(server, 'add_design_decision', {'decision': UNREPAIRABLE_DECISION})


class TestOutboxModeSpoolsTheResidue:
    @pytest.mark.asyncio
    async def test_the_refusal_names_the_spooled_entry(self, lane):
        payload = await refuse_a_decision(plan_tools.create_server(
            lane.artifacts, markup_outbox=True, channels=MarkupChannels.production(),
        ))

        assert payload['error_type'] == 'mcp_markup_unrepairable'
        assert payload['escalation_id'] is None
        spooled = Path(payload['residue_spool_path'])
        assert spooled.parent == lane.outbox_dir
        assert spooled.exists()
        assert 'residue_spool_path' in payload['hint']
        assert 'NOTHING WAS PRESERVED' not in payload['hint']

    @pytest.mark.asyncio
    async def test_nothing_reaches_the_queue_and_the_fact_journal_stays_direct(self, lane):
        await refuse_a_decision(plan_tools.create_server(
            lane.artifacts, markup_outbox=True, channels=MarkupChannels.production(),
        ))

        assert not escalation_queue_dir(lane.checkout).exists()
        facts = lane.journal_facts()
        assert FACT_MARKUP_DETECTED in facts
        assert markup_sink.MARKUP_RECORD_LOST_FACT not in facts

    @pytest.mark.asyncio
    async def test_delivery_files_the_spooled_residue_into_the_queue(self, lane):
        await refuse_a_decision(plan_tools.create_server(
            lane.artifacts, markup_outbox=True, channels=MarkupChannels.production(),
        ))

        # Off the loop, as the orchestrator relays it: the filing door refuses
        # a blocking filing on a thread running an event loop.
        report = await asyncio.to_thread(plan_tools.deliver_markup_outbox, lane.artifacts)

        assert report == markup_outbox.OutboxDelivery(filed=1, kept=0, rejected=0)
        (filed,) = lane.pending_residue()
        assert filed.detail.endswith(UNREPAIRABLE_DECISION)
        assert list(lane.outbox_dir.glob('*.json')) == []


class TestTheDefaultModeFilesDirectly:
    @pytest.mark.asyncio
    async def test_the_residue_is_queued_and_no_outbox_is_made(self, lane):
        payload = await refuse_a_decision(plan_tools.create_server(
            lane.artifacts, channels=MarkupChannels.production(),
        ))

        assert isinstance(payload['escalation_id'], str)
        assert 'residue_spool_path' not in payload
        assert len(lane.pending_residue()) == 1
        assert not lane.artifacts.artifact_path(MARKUP_OUTBOX).exists()


class TestTheOutboxIsATaskRootArtifact:
    def test_the_outbox_routes_to_the_task_root(self, tmp_path):
        artifacts = TaskArtifacts.for_task(tmp_path / 'lane', '1')

        assert artifacts.artifact_path(MARKUP_OUTBOX).is_relative_to(artifacts.task_root)


class TestTheLaunchFlagSelectsTheMode:
    def grant(self, lane: Lane) -> list[str]:
        return [*lane.root_args(), '--grants-enforced', '--grant', 'record_step_deviation']

    async def refuse_a_deviation(self, server: FastMCP) -> dict[str, Any]:
        return await refuse(server, 'record_step_deviation', {
            'step_id': 'step-1',
            'kind': 'other',
            'observed': UNREPAIRABLE_OBSERVED,
            'expected': 'x',
            'action_taken': 'y',
        })

    @pytest.mark.asyncio
    async def test_markup_outbox_spools(self, lane):
        server = plan_tools.server_from_argv([*self.grant(lane), '--markup-outbox'])

        payload = await self.refuse_a_deviation(server)

        assert payload['error_type'] == 'mcp_markup_unrepairable'
        assert Path(payload['residue_spool_path']).parent == lane.outbox_dir
        assert not escalation_queue_dir(lane.checkout).exists()

    @pytest.mark.asyncio
    async def test_without_the_flag_the_residue_is_queued(self, lane):
        server = plan_tools.server_from_argv(self.grant(lane))

        payload = await self.refuse_a_deviation(server)

        assert isinstance(payload['escalation_id'], str)
        assert 'residue_spool_path' not in payload
