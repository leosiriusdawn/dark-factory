"""``orchestrator.mcp.markup_sink.MarkupChannels``: where a boundary guard's markup records go.

Both servers' ``create_server`` take the bundle as a required keyword (PRD
``plans/review-all-s17-scheduler-seams-and-tick-state-prd.md`` D12). These
rows pin the production bundle's two channels, which queue a record lands in
and what happens when that queue cannot be opened, and that building the
bundle resolves nothing.
"""

from __future__ import annotations

import dataclasses
import subprocess

import pytest
from _git_checkouts import git, main_checkout_with_lane
from shared.project_layout import escalation_queue_dir

from orchestrator.mcp.markup_sink import MarkupChannels

pytestmark = pytest.mark.medium


class TestWhereTheRecordLands:
    """The production resolver decides which queue every record reaches."""

    def test_a_plain_checkout_resolves_to_its_own_root(self, tmp_path):
        """The relative-``.git`` branch: git answers ``.git``, not a path.

        Resolved against the worktree it was run in, which is what makes the
        branch correct rather than merely non-crashing.
        """
        checkout = tmp_path / 'repo'
        checkout.mkdir()
        git('init', cwd=checkout)

        resolve = MarkupChannels.production().resolve_project_root

        assert resolve(checkout) == checkout.resolve()

    def test_a_linked_worktree_resolves_to_the_MAIN_checkout(self, tmp_path):
        """The load-bearing case, and the reason it is not ``--show-toplevel``.

        Every task runs in a linked worktree, and its records belong in the ONE
        queue the fleet's watchers read — the main checkout's. ``--show-toplevel``
        would answer with the lane itself, filing each record into a directory
        that is deleted when the lane is reset.
        """
        checkout, lane = main_checkout_with_lane(tmp_path)

        resolve = MarkupChannels.production().resolve_project_root

        assert resolve(lane) == checkout.resolve()
        assert resolve(lane) != lane.resolve()

    def test_a_git_failure_degrades_to_None(self, tmp_path):
        """Outside any repository there is no answer — and no guess either."""
        assert MarkupChannels.production().resolve_project_root(tmp_path) is None

    def test_an_empty_answer_degrades_to_None(self, monkeypatch, tmp_path):
        """A git that succeeds while naming nothing is still no answer.

        ``Path('').parent`` is ``Path('.')``, so without the emptiness check
        this branch would silently file every record under the CWD.
        """
        monkeypatch.setattr(
            subprocess, 'run',
            lambda *a, **k: subprocess.CompletedProcess(a, 0, stdout='  \n', stderr=''),
        )

        assert MarkupChannels.production().resolve_project_root(tmp_path) is None


class TestAnUnopenableQueue:
    def test_degrades_to_None(self, tmp_path):
        """A queue whose directory cannot be opened costs the record, never the refusal."""
        # A file where the queue's parent directory belongs: the queue cannot
        # create its directory, as on a read-only or wedged filesystem.
        escalation_queue_dir(tmp_path).parent.parent.mkdir(parents=True, exist_ok=True)
        escalation_queue_dir(tmp_path).parent.write_text('not a directory', encoding='utf-8')

        assert MarkupChannels.production().open_escalation_channel(tmp_path) is None


class TestTheBundle:
    def test_building_the_production_bundle_resolves_nothing(self, monkeypatch):
        """Server startup pays nothing for it: resolution waits for the first record."""

        def git_must_not_run(*args, **kwargs):
            raise AssertionError('production() ran a subprocess')

        monkeypatch.setattr(subprocess, 'run', git_must_not_run)

        MarkupChannels.production()

    def test_it_is_immutable(self):
        pytest.raises(
            dataclasses.FrozenInstanceError,
            setattr, MarkupChannels.production(), 'resolve_project_root', lambda _worktree: None,
        )
