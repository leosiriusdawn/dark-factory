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

from pathlib import Path

import _plan_markup_fixtures
import _plan_tools_refusal
import pytest
from _git_checkouts import git, main_checkout_with_lane
from _markup_records import residue_record
from _markup_sink_rig import seed_plan
from _plan_tools_refusal import UNREPAIRABLE_DECISION, journal_facts, refuse
from escalation.queue import EscalationQueue
from shared.mcp_markup_middleware import FACT_MARKUP_DETECTED
from shared.project_layout import escalation_queue_dir

from orchestrator.artifacts import MARKUP_OUTBOX, TaskArtifacts
from orchestrator.evals.snapshots import eval_worktree_root
from orchestrator.mcp import (
    markup_journal,
    markup_outbox,
    markup_sink,
    plan_tools,
    verdict_tools,
)
from orchestrator.mcp.markup_sink import MarkupChannels

pytestmark = pytest.mark.medium

#: pytest finds a fixture by its name in the requesting module's namespace.
isolate_the_refusal_memo = _plan_markup_fixtures.isolate_the_refusal_memo
clear_pending_stamps = _plan_tools_refusal.clear_pending_stamps

#: The eval cell's plan subject. Any task id serves: no row reads it back.
SUBJECT = '15046'


class EvalCell:
    """A production main checkout, one task lane and one eval worktree linked off it, and the eval lane's artifact roots."""

    def __init__(self, tmp_path: Path) -> None:
        self.checkout, self.task_lane = main_checkout_with_lane(tmp_path.resolve())
        self.eval_root = eval_worktree_root(self.checkout)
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


class TestTheResolverAnswersTheStoreRoot:
    def test_an_eval_worktree_resolves_to_its_eval_worktree_root(self, cell):
        assert markup_sink.resolve_project_root(cell.worktree) == cell.eval_root

    def test_a_task_worktree_still_resolves_to_the_main_checkout(self, cell):
        assert markup_sink.resolve_project_root(cell.task_lane) == cell.checkout

    # write_set.py row 9b applies the rule to the RESOLVED worktree, so the
    # writer must too, or a caller's spelling of the path splits them.
    def test_a_relative_path_into_an_eval_worktree_resolves_to_its_eval_worktree_root(
        self, cell, monkeypatch,
    ):
        monkeypatch.chdir(cell.worktree)

        assert markup_sink.resolve_project_root(Path('.')) == cell.eval_root

    def test_a_symlink_to_an_eval_worktree_resolves_to_its_eval_worktree_root(self, cell, tmp_path):
        alias = tmp_path / 'alias'
        alias.symlink_to(cell.worktree, target_is_directory=True)

        assert markup_sink.resolve_project_root(alias) == cell.eval_root


class TestTheDirectChannelsStayInTheEvalRoot:
    @pytest.mark.asyncio
    async def test_a_refusal_journals_under_the_eval_root_and_touches_no_production_data(self, cell):
        payload = await refuse(
            plan_tools.create_server(cell.artifacts, channels=MarkupChannels.production()),
            'add_design_decision', {'decision': UNREPAIRABLE_DECISION},
        )

        assert payload['error_type'] == 'mcp_markup_unrepairable'
        facts = journal_facts(markup_journal.journal_path(cell.eval_root, 'plan-tools'))
        assert FACT_MARKUP_DETECTED in facts
        assert not cell.production_data.exists()


class TestTheOutboxRelaysFileIntoTheEvalRoot:
    @pytest.mark.parametrize(
        'spec, deliver',
        [
            (plan_tools.MARKUP_SINK_SPEC, plan_tools.deliver_markup_outbox),
            (verdict_tools.MARKUP_SINK_SPEC, verdict_tools.deliver_markup_outbox),
        ],
        ids=['plan-tools', 'verdict-tools'],
    )
    def test_a_relayed_entry_lands_in_the_eval_roots_queue(self, cell, spec, deliver):
        cell.spool_by_hand(spec.server_label)

        report = deliver(cell.artifacts)

        assert report.filed == 1
        # No status filter: the record is pending before κ2 (task 9810) and
        # resolved close_only after it, in this same queue either way.
        queue = EscalationQueue(escalation_queue_dir(cell.eval_root))
        assert len(queue.get_by_task(spec.residue_anchor_task_id)) == 1
        assert not cell.production_data.exists()
