"""A sandboxed verdict-tools spools its escalation records, and the orchestrator files them.

Since task 3262 the reviewer and the judge run inside the OS sandbox, which
keeps the main checkout's ``data/escalations`` read-only. So the orchestrator
launches their verdict-tools with ``--markup-outbox``: its escalation sink
spools to ``<task_root>/markup_outbox/verdict-tools/`` and
``verdict_tools.deliver_markup_outbox`` files that outbox into the queue after
the invocation, as plan-tools' does (task 7927). The fact journal stays direct
in both modes.

These rows drive the REAL server through ``fastmcp.Client``, the only idiom
that traverses its middleware (see ``test_verdict_tools_markup_registration.py``'s
module docstring), over a real main checkout and linked lane.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from _git_checkouts import main_checkout_with_lane
from _markup_corpus import corpus_specimen
from _markup_sink_rig import channels_rooted_at, seed_plan
from escalation.queue import EscalationQueue
from fastmcp import Client, FastMCP
from fastmcp.exceptions import ToolError
from shared.mcp_markup_middleware import FACT_MARKUP_DETECTED
from shared.project_layout import escalation_queue_dir

from orchestrator.artifacts import MARKUP_OUTBOX, TaskArtifacts
from orchestrator.mcp import markup_journal, markup_outbox, markup_sink, verdict_tools

pytestmark = pytest.mark.medium

SUBJECT = '3262'

#: The measured unrepairable payload ``test_verdict_tools_markup_registration``
#: pins as real. Unrepairability is a property of the value's own boundary, so
#: it serves the judge's ``reasoning`` too; each row asserts the outcome.
UNREPAIRABLE_REASONING: str = corpus_specimen('toolu_012YjuXbKZAMwNAo9WR4Pvjx')['value']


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
        return self.artifacts.artifact_path(MARKUP_OUTBOX) / 'verdict-tools'

    def root_args(self) -> list[str]:
        return [
            '--worktree', str(self.worktree),
            '--meta-root', str(self.lane_root),
            '--task-root', str(self.task_root),
            '--verdict-role', 'judge',
        ]

    def journal_facts(self) -> list[str]:
        path = markup_journal.journal_path(self.checkout, 'verdict-tools')
        if not path.exists():
            return []
        lines = path.read_text(encoding='utf-8').splitlines()
        return [json.loads(line)['fact'] for line in lines if line.strip()]

    def pending_residue(self) -> list[Any]:
        queue = EscalationQueue(escalation_queue_dir(self.checkout))
        return queue.get_by_task(
            verdict_tools.MARKUP_SINK_SPEC.residue_anchor_task_id, status='pending',
        )


@pytest.fixture
def lane(tmp_path: Path) -> Lane:
    return Lane(tmp_path)


async def refuse_a_verdict(server: FastMCP) -> dict[str, Any]:
    async with Client(server) as client:
        with pytest.raises(ToolError) as excinfo:
            await client.call_tool('submit_completion_verdict', {
                'complete': False,
                'reasoning': UNREPAIRABLE_REASONING,
                'uncovered_plan_steps': [],
                'substantive_work': False,
            })
    payload = json.loads(str(excinfo.value))
    assert payload['error_type'] == 'mcp_markup_unrepairable'
    return payload


def outbox_server(lane: Lane) -> FastMCP:
    return verdict_tools.create_server(
        lane.artifacts, 'judge', markup_outbox=True,
        channels=channels_rooted_at(lane.checkout),
    )


class TestOutboxModeSpoolsTheResidue:
    @pytest.mark.asyncio
    async def test_the_refusal_names_the_one_spooled_entry(self, lane):
        payload = await refuse_a_verdict(outbox_server(lane))

        assert payload['escalation_id'] is None
        spooled = Path(payload['residue_spool_path'])
        assert spooled.parent == lane.outbox_dir
        assert sorted(lane.outbox_dir.glob('*.json')) == [spooled]

    @pytest.mark.asyncio
    async def test_nothing_reaches_the_queue_and_the_fact_journal_stays_direct(self, lane):
        await refuse_a_verdict(outbox_server(lane))

        assert not escalation_queue_dir(lane.checkout).exists()
        facts = lane.journal_facts()
        assert FACT_MARKUP_DETECTED in facts
        assert markup_sink.MARKUP_RECORD_LOST_FACT not in facts

    @pytest.mark.asyncio
    async def test_delivery_files_the_spooled_residue_into_the_queue(self, lane):
        await refuse_a_verdict(outbox_server(lane))

        # Off the loop, as the orchestrator relays it: the filing door refuses
        # a blocking filing on a thread running an event loop.
        report = await asyncio.to_thread(verdict_tools.deliver_markup_outbox, lane.artifacts)

        assert report == markup_outbox.OutboxDelivery(filed=1, kept=0, rejected=0)
        (filed,) = lane.pending_residue()
        assert UNREPAIRABLE_REASONING in filed.detail
        assert filed.agent_role == verdict_tools.MARKUP_SINK_SPEC.agent_role
        assert list(lane.outbox_dir.glob('*.json')) == []


class TestTheDefaultModeFilesDirectly:
    @pytest.mark.asyncio
    async def test_the_residue_is_queued_and_no_outbox_is_made(self, lane):
        payload = await refuse_a_verdict(verdict_tools.create_server(
            lane.artifacts, 'judge', channels=channels_rooted_at(lane.checkout),
        ))

        assert isinstance(payload['escalation_id'], str)
        assert 'residue_spool_path' not in payload
        assert len(lane.pending_residue()) == 1
        assert not lane.artifacts.artifact_path(MARKUP_OUTBOX).exists()


class TestTheLaunchFlagSelectsTheMode:
    @pytest.mark.asyncio
    async def test_markup_outbox_spools(self, lane):
        server = verdict_tools.server_from_argv([*lane.root_args(), '--markup-outbox'])

        payload = await refuse_a_verdict(server)

        assert Path(payload['residue_spool_path']).parent == lane.outbox_dir
        assert not escalation_queue_dir(lane.checkout).exists()

    @pytest.mark.asyncio
    async def test_without_the_flag_the_residue_is_queued(self, lane):
        server = verdict_tools.server_from_argv(lane.root_args())

        payload = await refuse_a_verdict(server)

        assert isinstance(payload['escalation_id'], str)
        assert len(lane.pending_residue()) == 1
