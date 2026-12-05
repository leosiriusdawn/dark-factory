"""Tests for ``orchestrator.auto_eval_pair``: the auto-eval original/redo pair rule.

The pure rule (who holds whom, and what counts as a landed partner) is tested
directly on ``AutoEvalPair`` and ``PartnerLanding``. ``branch_adds_nothing`` is
tested against real git repositories built by ``_landing_git_scenarios``,
because what it answers is defined by what git does to rebased and merged
histories.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _landing_git_scenarios import (
    LandingRepo,
    build_merged_landing,
    build_rebased_landing,
    build_unlanded_branch,
)

from orchestrator.auto_eval_pair import AutoEvalPair, PartnerLanding, branch_adds_nothing
from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps

pytestmark = pytest.mark.medium


def _row(task_id: str, metadata: object, status: str = 'pending') -> dict[str, Any]:
    return {'id': task_id, 'status': status, 'metadata': metadata}


class TestAutoEvalPairOf:
    def test_redo_row_parses_as_redo(self) -> None:
        pair = AutoEvalPair.of(_row('9', {'auto_eval_redo': True, 'auto_eval_pair': '7'}))

        assert pair == AutoEvalPair(task_id='9', partner_id='7', is_redo=True)

    def test_original_row_parses_as_original(self) -> None:
        pair = AutoEvalPair.of(_row('7', {'auto_eval_pair': '9'}))

        assert pair == AutoEvalPair(task_id='7', partner_id='9', is_redo=False)

    def test_int_partner_id_is_normalised_to_str(self) -> None:
        pair = AutoEvalPair.of({'id': 7, 'metadata': {'auto_eval_pair': 9}})

        assert pair == AutoEvalPair(task_id='7', partner_id='9', is_redo=False)

    @pytest.mark.parametrize(
        'row',
        [
            _row('7', {}),
            _row('7', {'auto_eval_pair': ''}),
            _row('7', {'auto_eval_pair': '   '}),
            _row('7', {'auto_eval_pair': None}),
            _row('7', 'not-a-dict'),
            _row('7', None),
            _row('7', {'auto_eval_pair': '7'}),
            _row('7', {'auto_eval_pair': ' 7 '}),
        ],
        ids=['absent', 'blank', 'whitespace', 'none', 'str-metadata', 'none-metadata', 'self', 'self-padded'],
    )
    def test_unpaired_rows_parse_to_none(self, row: dict[str, Any]) -> None:
        assert AutoEvalPair.of(row) is None


_ORIGINAL = AutoEvalPair(task_id='7', partner_id='9', is_redo=False)
_REDO = AutoEvalPair(task_id='9', partner_id='7', is_redo=True)


class TestPartnerBlocks:
    @pytest.mark.parametrize('pair', [_ORIGINAL, _REDO], ids=['original', 'redo'])
    @pytest.mark.parametrize('status', ['in-progress', 'review', 'merge-deferred', 'infra-hold'])
    def test_in_flight_partner_holds_either_half(self, pair: AutoEvalPair, status: str) -> None:
        assert pair.partner_blocks(status) is True

    def test_pending_redo_holds_the_original(self) -> None:
        assert _ORIGINAL.partner_blocks('pending') is True

    def test_pending_original_does_not_hold_the_redo(self) -> None:
        assert _REDO.partner_blocks('pending') is False

    @pytest.mark.parametrize('pair', [_ORIGINAL, _REDO], ids=['original', 'redo'])
    @pytest.mark.parametrize('status', ['blocked', 'deferred', 'cancelled', 'done', None])
    def test_settled_or_absent_partner_holds_neither_half(
        self, pair: AutoEvalPair, status: str | None
    ) -> None:
        assert pair.partner_blocks(status) is False


def _done_row(done_provenance: object) -> dict[str, Any]:
    return _row('9', {'done_provenance': done_provenance}, status='done')


class TestPartnerLandingOf:
    def test_merged_partner_yields_its_commit(self) -> None:
        landing = PartnerLanding.of('9', _done_row({'kind': 'merged', 'commit': 'abc123'}))

        assert landing == PartnerLanding(partner_id='9', commit='abc123', kind='merged')

    def test_found_on_main_partner_yields_its_commit(self) -> None:
        landing = PartnerLanding.of(
            '9', _done_row({'kind': 'found_on_main', 'commit': 'def456', 'note': 'landed by 12'})
        )

        assert landing == PartnerLanding(partner_id='9', commit='def456', kind='found_on_main')

    @pytest.mark.parametrize(
        'row',
        [
            _done_row({'kind': 'operational-verified', 'escalation_id': 'esc-1', 'note': 'ran it'}),
            _done_row({'kind': 'merged'}),
            _done_row({'kind': 'not-a-kind', 'commit': 'abc123'}),
            _done_row('not-a-dict'),
            _row('9', {}, status='done'),
            _row('9', None, status='done'),
            _row('9', {'done_provenance': {'kind': 'merged', 'commit': 'abc123'}}, status='blocked'),
            None,
        ],
        ids=[
            'commit-less-kind',
            'merged-without-commit',
            'unknown-kind',
            'malformed',
            'no-provenance',
            'no-metadata',
            'not-done',
            'no-row',
        ],
    )
    def test_rows_without_landing_evidence_yield_none(self, row: dict[str, Any] | None) -> None:
        assert PartnerLanding.of('9', row) is None


def test_partner_landing_note_names_partner_and_commit() -> None:
    note = PartnerLanding(partner_id='9', commit='abc123', kind='merged').note('7')

    assert '9' in note
    assert 'abc123' in note


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    """A temporary git repository with an initial commit on ``main``."""
    root = tmp_path / 'repo'
    root.mkdir()
    repo = LandingRepo.init(root)
    repo.git('config', 'user.email', 'test@test.com')
    repo.git('config', 'user.name', 'Test')
    repo.commit('chore: initial commit', {'README.md': '# Test\n'})
    return root


@pytest.fixture
def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
    )


@pytest.fixture
def git_ops(git_config: GitConfig, git_repo: Path) -> GitOps:
    return GitOps(git_config, git_repo)


@pytest.fixture
def repo(git_repo: Path) -> LandingRepo:
    return LandingRepo(git_repo)


@pytest.mark.asyncio
class TestBranchAddsNothing:
    async def test_absent_branch_adds_nothing(self, git_ops: GitOps) -> None:
        assert await branch_adds_nothing(git_ops, 'task/2667') is True

    async def test_merged_branch_adds_nothing(self, git_ops: GitOps, repo: LandingRepo) -> None:
        scenario = build_merged_landing(repo)

        assert await branch_adds_nothing(git_ops, scenario.branch) is True

    async def test_rebased_branch_whose_patches_are_on_main_adds_nothing(
        self, git_ops: GitOps, repo: LandingRepo
    ) -> None:
        scenario = build_rebased_landing(repo)

        assert await branch_adds_nothing(git_ops, scenario.branch) is True

    async def test_branch_at_main_with_no_commits_of_its_own_adds_nothing(
        self, git_ops: GitOps, repo: LandingRepo
    ) -> None:
        repo.git('branch', 'task/2667', 'main')

        assert await branch_adds_nothing(git_ops, 'task/2667') is True

    async def test_unlanded_branch_adds_something(self, git_ops: GitOps, repo: LandingRepo) -> None:
        scenario = build_unlanded_branch(repo)

        assert await branch_adds_nothing(git_ops, scenario.branch) is False
