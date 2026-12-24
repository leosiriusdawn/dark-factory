"""Each merge verify's per-file run reasons, decoded over its own tree's enumeration (PRD A7 leaf R3)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _stage1_figures_fixtures import FixtureRepo

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import RunReason
from orchestrator.merge_test_schedule.plan import enumerate_test_files, enumeration_digest
from orchestrator.merge_test_schedule.run_reason_code import FileRunCode, encode_run_reasons
from orchestrator.verify_cache.merge_verified_trees import (
    MalformedScheduleBlock,
    MergeVerify,
    NoScheduleBlock,
    RunReasonsBlock,
    ScheduleRunReasons,
)
from orchestrator.verify_cache.observation_store import TestRef
from orchestrator.verify_cache.stage1.run_reasons import (
    FileReasons,
    NoBlock,
    NoFileForTest,
    ResolvedFile,
    Undecodable,
    file_of,
    read_run_reasons,
)

AT = datetime(2026, 12, 13, 3, 0, tzinfo=UTC)
TEST_FILES = ('pkg/tests/test_a.py', 'pkg/tests/test_b.py', 'tests/test_root.py')
ENUMERATION = tuple(sorted(TEST_FILES))
CODES = (
    FileRunCode(RunReason.CHANGED),
    FileRunCode(RunReason.VALUE, bound_due=True),
    FileRunCode(None),
)


@dataclass
class _CountingGit:
    """A ScheduleGit that counts its tree reads and answers them through a real GitCli."""

    inner: GitCli
    tree_reads: list[str] = field(default_factory=list)

    def resolve_commit(self, rev: str) -> str | None:
        return self.inner.resolve_commit(rev)

    def main_head(self) -> str | None:
        return self.inner.main_head()

    def first_parent(self, commit: str, limit: int) -> tuple[str, ...] | None:
        return self.inner.first_parent(commit, limit)

    def tree_entries(self, commit: str) -> Mapping[str, str] | None:
        self.tree_reads.append(commit)
        return self.inner.tree_entries(commit)

    def changed_paths(self, a: str, b: str) -> frozenset[str] | None:
        return self.inner.changed_paths(a, b)

    def merge_base(self, a: str, b: str) -> str | None:
        return self.inner.merge_base(a, b)

    def is_ancestor(self, a: str, b: str) -> bool | None:
        return self.inner.is_ancestor(a, b)

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None:
        return self.inner.blobs(ids)


@pytest.fixture
def repo(tmp_path: Path) -> FixtureRepo:
    return FixtureRepo.create(tmp_path)


@pytest.fixture
def head(repo: FixtureRepo) -> str:
    files: dict[str, str | None] = {path: 'def test_x():\n    pass\n' for path in TEST_FILES}
    files['pkg/helper.py'] = 'X = 1\n'
    return repo.commit_on_main(files, 'tests')


def _verify(event_id: int, sha: str | None, block: RunReasonsBlock) -> MergeVerify:
    return MergeVerify(event_id, AT, str(event_id), sha, block)


def _block(digest: str = enumeration_digest(ENUMERATION)) -> ScheduleRunReasons:
    return ScheduleRunReasons(digest, encode_run_reasons(CODES))


@pytest.mark.medium
class TestRead:
    def test_a_matching_block_maps_each_test_file_of_the_tree_to_its_code(self, repo: FixtureRepo, head: str) -> None:
        git = GitCli(repo.checkout)
        tree = git.tree_entries(head)
        assert tree is not None and enumerate_test_files(tree) == ENUMERATION

        reasons = read_run_reasons([_verify(1, head, _block())], git)

        assert reasons == {1: FileReasons(dict(zip(ENUMERATION, CODES, strict=True)))}

    def test_a_block_over_another_enumeration_is_undecodable_naming_both_digests(
        self, repo: FixtureRepo, head: str
    ) -> None:
        other = enumeration_digest(['tests/test_other.py'])

        (answer,) = read_run_reasons([_verify(1, head, _block(other))], GitCli(repo.checkout)).values()

        assert isinstance(answer, Undecodable)
        assert other in answer.detail
        assert enumeration_digest(ENUMERATION) in answer.detail

    def test_no_block_answers_no_block_without_reading_the_tree(self, repo: FixtureRepo, head: str) -> None:
        git = _CountingGit(GitCli(repo.checkout))

        assert read_run_reasons([_verify(1, head, NoScheduleBlock())], git) == {1: NoBlock()}
        assert git.tree_reads == []

    def test_a_malformed_block_is_undecodable_with_its_reason(self, repo: FixtureRepo, head: str) -> None:
        block = MalformedScheduleBlock('run_reasons is a int, not a string')

        assert read_run_reasons([_verify(1, head, block)], GitCli(repo.checkout)) == {
            1: Undecodable('run_reasons is a int, not a string')
        }

    @pytest.mark.parametrize('sha', ['f' * 40, None], ids=['unreadable commit', 'no commit'])
    def test_a_commit_git_cannot_read_is_undecodable_naming_it(self, repo: FixtureRepo, sha: str | None) -> None:
        (answer,) = read_run_reasons([_verify(1, sha, _block())], GitCli(repo.checkout)).values()

        assert isinstance(answer, Undecodable)
        assert str(sha) in answer.detail

    def test_two_events_at_one_commit_read_its_tree_once(self, repo: FixtureRepo, head: str) -> None:
        git = _CountingGit(GitCli(repo.checkout))

        reasons = read_run_reasons([_verify(1, head, _block()), _verify(2, head, _block())], git)

        assert reasons[1] == reasons[2]
        assert isinstance(reasons[1], FileReasons)
        assert git.tree_reads == [head]


class TestFileOf:
    REASONS = FileReasons(dict(zip(ENUMERATION, CODES, strict=True)))

    @pytest.mark.parametrize(
        ('ref', 'path'),
        [
            (TestRef('pkg', 'tests/test_a.py::test_x'), 'pkg/tests/test_a.py'),
            (TestRef('pkg', 'tests/test_root.py::test_x'), 'tests/test_root.py'),
        ],
        ids=['under its module', 'at the tree root'],
    )
    def test_a_test_resolves_to_its_file_as_the_keying_does(self, ref: TestRef, path: str) -> None:
        assert file_of(ref, self.REASONS) == ResolvedFile(path, self.REASONS.files[path])

    def test_a_test_whose_file_the_block_does_not_name_is_answered_so(self) -> None:
        answer = file_of(TestRef('pkg', 'tests/test_gone.py::test_x'), self.REASONS)

        assert isinstance(answer, NoFileForTest)
        assert answer.candidates == ('pkg/tests/test_gone.py', 'tests/test_gone.py')
