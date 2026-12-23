"""An eval cell's markup channels write under its eval worktree root, never the production checkout's data/.

Leo's hermeticity rule (plans/review-all-s1-one-escalation-filing-entry-point-prd.md
D14): eval output must not leak out of the eval in any way. An eval cell runs in a
LINKED worktree of the production checkout, so ``git rev-parse --git-common-dir``
names the production checkout. Every markup channel (plan-tools' and
verdict-tools' direct escalation sink, the fact journal, and the orchestrator's
outbox relays) resolves its root through
``orchestrator/src/orchestrator/mcp/markup_sink.py::resolve_project_root``, which
answers the eval worktree root for an eval worktree (task 15046).

These rows never assert whether an escalation was FILED for an eval cell: that
answer changes when κ2 (task 9810) lands. They pin what holds either way: what
the channel writes lands under the eval worktree root, and nothing lands under
the production checkout's ``data/``.

Driven over REAL git: a committed main checkout and a linked worktree under a
``*-eval-worktrees`` root, as ``evals/snapshots.py::create_eval_worktree`` lays it
out.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import _plan_markup_fixtures
import pytest
from _git_checkouts import git
from _markup_corpus import corpus_specimen
from _markup_records import residue_record
from _markup_sink_rig import seed_plan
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
    verdict_tools,
)

pytestmark = pytest.mark.medium

#: pytest finds a fixture by its name in the requesting module's namespace.
isolate_the_refusal_memo = _plan_markup_fixtures.isolate_the_refusal_memo

SUBJECT = '7927'

#: The measured plan-tools unrepairable payload ``test_plan_tools_markup_guard``
#: pins as real.
UNREPAIRABLE_DECISION: str = corpus_specimen('toolu_01CX8okLpKgz5auenVYQzY23')['value']


@pytest.fixture(autouse=True)
def _clear_pending_stamps():
    """plan-tools' stamp buffer is process-global; one row must not inflate the next."""
    plan_markup_stamp.clear_pending()
    yield
    plan_markup_stamp.clear_pending()


class EvalCell:
    """A production main checkout, one eval worktree linked off it, and that lane's artifact roots."""

    def __init__(self, tmp_path: Path) -> None:
        base = tmp_path.resolve()
        self.checkout = base / 'proj'
        self.checkout.mkdir()
        git('init', cwd=self.checkout)
        git('config', 'user.email', 't@t', cwd=self.checkout)
        git('config', 'user.name', 't', cwd=self.checkout)
        git('commit', '--allow-empty', '-m', 'root', cwd=self.checkout)
        self.eval_root = base / 'proj-eval-worktrees'
        self.worktree = self.eval_root / 'df_task_1' / 'run-1'
        git('worktree', 'add', str(self.worktree), '-b', 'eval/run-1', cwd=self.checkout)
        lane_root = self.worktree.parent / '.task-meta' / self.worktree.name
        task_root = self.worktree.parent / '.task-meta' / 'task-1'
        lane_root.mkdir(parents=True)
        task_root.mkdir(parents=True)
        self.artifacts = TaskArtifacts(self.worktree, lane_root, task_root)
        seed_plan(self.artifacts, SUBJECT)

    @property
    def production_data(self) -> Path:
        return self.checkout / 'data'

    def link_task_worktree(self) -> Path:
        task_lane = self.checkout / '.worktrees' / '1'
        git('worktree', 'add', str(task_lane), '-b', 'task/1', cwd=self.checkout)
        return task_lane

    def spool_by_hand(self, server_label: str) -> None:
        """One outbox entry, written as the sandboxed server's sink would have spooled it."""
        records_dir = self.artifacts.artifact_path(MARKUP_OUTBOX) / server_label
        records_dir.mkdir(parents=True)
        entry = markup_outbox.OutboxEntry(
            self.worktree, SUBJECT, residue_record(UNREPAIRABLE_DECISION),
        )
        (records_dir / 'entry-1.json').write_text(entry.to_json(), encoding='utf-8')


@pytest.fixture
def cell(tmp_path: Path) -> EvalCell:
    return EvalCell(tmp_path)


async def refuse(server: FastMCP, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
    async with Client(server) as client:
        with pytest.raises(ToolError) as excinfo:
            await client.call_tool(tool, arguments)
    return json.loads(str(excinfo.value))


def journal_facts(path: Path) -> list[str]:
    if not path.exists():
        return []
    lines = path.read_text(encoding='utf-8').splitlines()
    return [json.loads(line)['fact'] for line in lines if line.strip()]


class TestTheResolverAnswersTheStoreRoot:
    def test_an_eval_worktree_resolves_to_its_eval_worktree_root(self, cell):
        assert markup_sink.resolve_project_root(cell.worktree) == cell.eval_root

    def test_a_task_worktree_still_resolves_to_the_main_checkout(self, cell):
        assert markup_sink.resolve_project_root(cell.link_task_worktree()) == cell.checkout


class TestTheDirectChannelsStayInTheEvalRoot:
    @pytest.mark.asyncio
    async def test_a_refusal_journals_under_the_eval_root_and_touches_no_production_data(self, cell):
        payload = await refuse(
            plan_tools.create_server(cell.artifacts),
            'add_design_decision', {'decision': UNREPAIRABLE_DECISION},
        )

        assert payload['error_type'] == 'mcp_markup_unrepairable'
        facts = journal_facts(markup_journal.journal_path(cell.eval_root, 'plan-tools'))
        assert FACT_MARKUP_DETECTED in facts
        assert not cell.production_data.exists()


class TestTheOutboxRelaysFileIntoTheEvalRoot:
    @pytest.mark.parametrize(
        'server_label, deliver',
        [
            (plan_tools.MARKUP_SINK_SPEC.server_label, plan_tools.deliver_markup_outbox),
            (verdict_tools.MARKUP_SINK_SPEC.server_label, verdict_tools.deliver_markup_outbox),
        ],
        ids=['plan-tools', 'verdict-tools'],
    )
    def test_a_relayed_entry_lands_in_the_eval_roots_queue(self, cell, server_label, deliver):
        cell.spool_by_hand(server_label)

        report = deliver(cell.artifacts)

        assert report.filed == 1
        assert escalation_queue_dir(cell.eval_root).exists()
        assert not cell.production_data.exists()
