"""Tests for ``orchestrator.auto_eval_pair``: the auto-eval original/redo pair rule.

The pure rule (who holds whom, and what counts as a landed partner) is tested
directly on ``AutoEvalPair`` and ``PartnerLanding``. ``branch_adds_nothing`` is
tested against real git repositories built by ``_landing_git_scenarios``,
because what it answers is defined by what git does to rebased and merged
histories.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _landing_git_scenarios import (
    LandingRepo,
    build_merged_landing,
    build_rebased_landing,
    build_unlanded_branch,
)

from orchestrator.auto_eval_pair import (
    AutoEvalPair,
    AutoEvalPairGate,
    PartnerLanding,
    ResumeHold,
    branch_adds_nothing,
)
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


_ORIGINAL_ROW = _row('7', {'auto_eval_pair': '9'})
_REDO_ROW = _row('9', {'auto_eval_redo': True, 'auto_eval_pair': '7'})
_MERGED_PARTNER = _done_row({'kind': 'merged', 'commit': 'c0ffee'})


class _FakePorts:
    """The gate's five ports, each an AsyncMock that records its awaits."""

    def __init__(
        self,
        *,
        rows: Mapping[str, Mapping[str, Any] | None] | None = None,
        adds_nothing: bool | None = True,
        block: object | None = None,
        vetoed: bool = False,
    ) -> None:
        rows = dict(rows or {})
        self.read_task = AsyncMock(side_effect=lambda tid: rows.get(tid))
        self.branch_adds_nothing = AsyncMock(return_value=adds_nothing)
        self.delivered_checks_block = AsyncMock(return_value=block)
        self.done_flip_vetoed = AsyncMock(return_value=vetoed)
        self.mark_found_on_main = AsyncMock(return_value=True)

    def gate(self) -> AutoEvalPairGate:
        return AutoEvalPairGate(
            read_task=self.read_task,
            branch_adds_nothing=self.branch_adds_nothing,
            delivered_checks_block=self.delivered_checks_block,
            done_flip_vetoed=self.done_flip_vetoed,
            mark_found_on_main=self.mark_found_on_main,
        )


@pytest.mark.asyncio
class TestDispatchHold:
    async def test_unpaired_task_is_not_held_and_reads_nothing(self) -> None:
        ports = _FakePorts()

        assert await ports.gate().dispatch_hold(_row('5', {}), {}) is False
        ports.read_task.assert_not_awaited()

    async def test_original_is_held_by_a_pending_redo_without_a_read(self) -> None:
        ports = _FakePorts()

        assert await ports.gate().dispatch_hold(_ORIGINAL_ROW, {'9': 'pending'}) is True
        ports.read_task.assert_not_awaited()

    async def test_redo_is_not_held_by_a_blocked_original(self) -> None:
        ports = _FakePorts()

        assert await ports.gate().dispatch_hold(_REDO_ROW, {'7': 'blocked'}) is False

    async def test_partner_of_a_merged_half_is_closed_found_on_main(self) -> None:
        ports = _FakePorts(rows={'9': _MERGED_PARTNER}, adds_nothing=True, block=None)

        withheld = await ports.gate().dispatch_hold(_ORIGINAL_ROW, {})

        assert withheld is True
        ports.mark_found_on_main.assert_awaited_once()
        call = ports.mark_found_on_main.await_args
        assert call is not None
        task_id, sha, note, _reason = call.args
        assert (task_id, sha) == ('7', 'c0ffee')
        assert '9' in note
        assert 'c0ffee' in note
        ports.done_flip_vetoed.assert_awaited_once_with('7')

    async def test_open_escalation_vetoes_the_partner_landed_close(self) -> None:
        ports = _FakePorts(rows={'9': _MERGED_PARTNER}, adds_nothing=True, block=None, vetoed=True)

        assert await ports.gate().dispatch_hold(_ORIGINAL_ROW, {}) is False
        ports.mark_found_on_main.assert_not_awaited()
        ports.done_flip_vetoed.assert_awaited_once_with('7')

    @pytest.mark.parametrize('adds_nothing', [False, None], ids=['adds-something', 'unreadable'])
    async def test_landed_partner_does_not_close_a_branch_that_may_add_work(
        self, adds_nothing: bool | None
    ) -> None:
        ports = _FakePorts(rows={'9': _MERGED_PARTNER}, adds_nothing=adds_nothing)

        assert await ports.gate().dispatch_hold(_ORIGINAL_ROW, {}) is False
        ports.mark_found_on_main.assert_not_awaited()

    @pytest.mark.parametrize(
        ('reopen_at', 'partner_provenance'),
        [
            ('2026-12-04T10:00:00+00:00', {'kind': 'merged', 'commit': 'c0ffee', 'stamped_at': '2026-12-03T10:00:00+00:00'}),
            ('2026-12-03T10:00:00+00:00', {'kind': 'merged', 'commit': 'c0ffee', 'stamped_at': '2026-12-03T10:00:00+00:00'}),
            ('2026-12-04T10:00:00+00:00', {'kind': 'merged', 'commit': 'c0ffee'}),
            ('not-a-timestamp', {'kind': 'merged', 'commit': 'c0ffee', 'stamped_at': '2026-12-03T10:00:00+00:00'}),
        ],
        ids=['reopened-after-landing', 'reopened-at-landing', 'landing-undated', 'reopen-unparseable'],
    )
    async def test_half_reopened_since_its_partner_landed_dispatches_without_a_close(
        self, reopen_at: str, partner_provenance: dict[str, str]
    ) -> None:
        reopened = _row('7', {'auto_eval_pair': '9', 'reopen_at': reopen_at})
        ports = _FakePorts(rows={'9': _done_row(partner_provenance)})

        assert await ports.gate().dispatch_hold(reopened, {}) is False
        ports.mark_found_on_main.assert_not_awaited()

    async def test_half_reopened_before_its_partner_landed_is_closed(self) -> None:
        reopened = _row('7', {'auto_eval_pair': '9', 'reopen_at': '2026-12-02T10:00:00+00:00'})
        partner = _done_row({'kind': 'merged', 'commit': 'c0ffee', 'stamped_at': '2026-12-03T10:00:00Z'})
        ports = _FakePorts(rows={'9': partner})

        assert await ports.gate().dispatch_hold(reopened, {}) is True
        ports.mark_found_on_main.assert_awaited_once()

    async def test_capability_guard_refusal_dispatches_without_a_close(self) -> None:
        ports = _FakePorts(rows={'9': _MERGED_PARTNER}, block=object())

        assert await ports.gate().dispatch_hold(_ORIGINAL_ROW, {}) is False
        ports.mark_found_on_main.assert_not_awaited()
        ports.branch_adds_nothing.assert_not_awaited()

    async def test_cancelled_partner_does_not_hold(self) -> None:
        ports = _FakePorts(rows={'9': _row('9', {}, status='cancelled')})

        assert await ports.gate().dispatch_hold(_ORIGINAL_ROW, {}) is False
        ports.mark_found_on_main.assert_not_awaited()

    async def test_partner_read_as_infra_hold_holds_without_a_close(self) -> None:
        ports = _FakePorts(rows={'9': _row('9', {}, status='infra-hold')})

        assert await ports.gate().dispatch_hold(_ORIGINAL_ROW, {}) is True
        ports.mark_found_on_main.assert_not_awaited()

    async def test_unreadable_partner_fails_open(self) -> None:
        ports = _FakePorts(rows={'9': None})

        assert await ports.gate().dispatch_hold(_ORIGINAL_ROW, {}) is False

    async def test_done_partner_in_the_status_map_is_still_read_and_closed(self) -> None:
        ports = _FakePorts(rows={'9': _MERGED_PARTNER})

        assert await ports.gate().dispatch_hold(_ORIGINAL_ROW, {'9': 'done'}) is True
        ports.read_task.assert_awaited_once_with('9')
        ports.mark_found_on_main.assert_awaited_once()


@pytest.mark.asyncio
class TestResumeHold:
    async def test_original_with_a_pending_redo_is_held(self) -> None:
        ports = _FakePorts(rows={'9': _row('9', {}, status='pending')})

        hold = await ports.gate().resume_hold(_ORIGINAL_ROW)

        assert hold == ResumeHold(task_id='7', partner_id='9', partner_status='pending')
        assert hold is not None
        assert '9' in hold.note()
        assert 'pending' in hold.note()

    async def test_original_with_a_blocked_redo_is_not_held(self) -> None:
        ports = _FakePorts(rows={'9': _row('9', {}, status='blocked')})

        assert await ports.gate().resume_hold(_ORIGINAL_ROW) is None

    async def test_redo_with_a_blocked_original_is_not_held(self) -> None:
        ports = _FakePorts(rows={'7': _row('7', {}, status='blocked')})

        assert await ports.gate().resume_hold(_REDO_ROW) is None

    async def test_unpaired_task_is_not_held_and_reads_nothing(self) -> None:
        ports = _FakePorts()

        assert await ports.gate().resume_hold(_row('5', {})) is None
        ports.read_task.assert_not_awaited()
