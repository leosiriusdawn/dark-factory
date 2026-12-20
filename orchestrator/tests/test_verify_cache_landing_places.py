"""Fall-back places added and removed per first-parent landing on main (task 13330, PRD A7 leaf R2, row 42)."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _scene_git import commit
from _stage1_figures_fixtures import FixtureRepo
from _stage1_report_fixtures import budget_spent_once, spent_budget

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.verify_cache.graph_parts import MemoizedParts, PartStore
from orchestrator.verify_cache.keyed_pairs import RecordAbsent
from orchestrator.verify_cache.landing_places import (
    Landing,
    LandingPlaces,
    Landings,
    LandingsRecord,
    NotOnLine,
    UnreadableLanding,
    advance_landings,
    landings,
    landings_path,
    places_changed,
    read_landings,
    write_landings,
)
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.source_model import RULE_VERSION, FallbackReason, Place

pytestmark = pytest.mark.medium

NOW = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)
PLAIN = 'def f(x):\n    return x\n'
DYNAMIC = 'def f(x, name):\n    return getattr(x, name)\n'
PLACE_M = Place('pkg/m.py', 'f', FallbackReason.COMPUTED_GETATTR)
PLACE_N = Place('pkg/n.py', 'f', FallbackReason.COMPUTED_GETATTR)


@pytest.fixture
def repo(tmp_path: Path) -> FixtureRepo:
    return FixtureRepo.create(tmp_path)


def _parts(tmp_path: Path) -> MemoizedParts:
    return MemoizedParts(PartStore(tmp_path / 'parts.db'))


@dataclass
class _DiffWatchingGit:
    """*cli*'s landing reads, noting the commit of each landing it is asked to diff."""

    cli: GitCli
    diffed: list[str] = field(default_factory=list)

    def first_parent(self, commit: str, limit: int) -> tuple[str, ...] | None:
        return self.cli.first_parent(commit, limit)

    def changed_paths(self, a: str, b: str) -> frozenset[str] | None:
        self.diffed.append(b)
        return self.cli.changed_paths(a, b)

    def tree_entries(self, commit: str) -> Mapping[str, str] | None:
        return self.cli.tree_entries(commit)

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None:
        return self.cli.blobs(ids)


class TestLandings:
    def test_each_first_parent_landing_after_the_head_up_to_the_commit_oldest_first(self, repo: FixtureRepo) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        one = repo.commit_on_main({'a.txt': '1'}, 'one')
        two = repo.commit_on_main({'a.txt': '2'}, 'two')
        three = repo.commit_on_main({'a.txt': '3'}, 'three')

        found = landings(GitCli(repo.checkout), base, three)

        assert found == Landings((Landing(base, one), Landing(one, two), Landing(two, three)))

    def test_the_head_itself_gives_no_landing(self, repo: FixtureRepo) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')

        assert landings(GitCli(repo.checkout), base, base) == Landings(())

    def test_a_head_off_the_first_parent_line_says_so(self, repo: FixtureRepo) -> None:
        tip = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        side = commit(repo.lane, 'side', {'side.txt': 'x'})

        found = landings(GitCli(repo.checkout), side, tip)

        assert isinstance(found, NotOnLine)
        assert side in found.reason

    def test_a_head_beyond_the_scan_limit_says_so_rather_than_guessing(self, repo: FixtureRepo) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        repo.commit_on_main({'a.txt': '1'}, 'one')
        repo.commit_on_main({'a.txt': '2'}, 'two')
        tip = repo.commit_on_main({'a.txt': '3'}, 'three')

        assert isinstance(landings(GitCli(repo.checkout), base, tip, scan_limit=2), NotOnLine)

    def test_a_commit_git_cannot_read_says_so(self, repo: FixtureRepo) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')

        assert isinstance(landings(GitCli(repo.checkout), base, 'f' * 40), NotOnLine)


class TestPlacesChanged:
    def test_adding_a_computed_getattr_adds_one_place(self, repo: FixtureRepo, tmp_path: Path) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        landed = repo.commit_on_main({'pkg/m.py': DYNAMIC}, 'dynamic')

        found = places_changed(GitCli(repo.checkout), _parts(tmp_path), base, landed, now=NOW)

        assert found == LandingPlaces(base, landed, added=(PLACE_M,), removed=())

    def test_removing_the_call_removes_one_place(self, repo: FixtureRepo, tmp_path: Path) -> None:
        base = repo.commit_on_main({'pkg/m.py': DYNAMIC}, 'base')
        landed = repo.commit_on_main({'pkg/m.py': PLAIN}, 'plain again')

        found = places_changed(GitCli(repo.checkout), _parts(tmp_path), base, landed, now=NOW)

        assert found == LandingPlaces(base, landed, added=(), removed=(PLACE_M,))

    def test_renaming_the_file_removes_one_place_and_adds_one(self, repo: FixtureRepo, tmp_path: Path) -> None:
        base = repo.commit_on_main({'pkg/m.py': DYNAMIC}, 'base')
        landed = repo.commit_on_main({'pkg/m.py': None, 'pkg/n.py': DYNAMIC}, 'rename')

        found = places_changed(GitCli(repo.checkout), _parts(tmp_path), base, landed, now=NOW)

        assert found == LandingPlaces(base, landed, added=(PLACE_N,), removed=(PLACE_M,))

    def test_a_landing_touching_no_python_file_changes_no_place(self, repo: FixtureRepo, tmp_path: Path) -> None:
        base = repo.commit_on_main({'pkg/m.py': DYNAMIC}, 'base')
        landed = repo.commit_on_main({'README.md': '# hi\n'}, 'docs')

        found = places_changed(GitCli(repo.checkout), _parts(tmp_path), base, landed, now=NOW)

        assert found == LandingPlaces(base, landed, added=(), removed=())

    def test_a_commit_git_cannot_read_is_an_unreadable_landing_with_the_reason(
        self, repo: FixtureRepo, tmp_path: Path,
    ) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        missing = 'f' * 40

        found = places_changed(GitCli(repo.checkout), _parts(tmp_path), base, missing, now=NOW)

        assert isinstance(found, UnreadableLanding)
        assert (found.parent, found.commit) == (base, missing)
        assert found.reason


class TestRecord:
    def test_the_record_lives_under_the_main_checkouts_report_data(self, tmp_path: Path) -> None:
        assert landings_path(tmp_path) == tmp_path / 'data' / 'verify_cache' / 'report' / 'landings.json'

    def test_the_record_round_trips_keyed_by_commit(self, tmp_path: Path) -> None:
        record = LandingsRecord({
            'c1': LandingPlaces('c0', 'c1', added=(PLACE_M,), removed=()),
            'c2': LandingPlaces('c1', 'c2', added=(PLACE_N,), removed=(PLACE_M,)),
            'c3': UnreadableLanding('c2', 'c3', 'cannot read'),
        })

        write_landings(tmp_path, record)

        assert read_landings(tmp_path) == record
        assert json.loads(landings_path(tmp_path).read_text())['rule_version'] == RULE_VERSION

    def test_a_missing_record_reads_as_absent(self, tmp_path: Path) -> None:
        assert isinstance(read_landings(tmp_path), RecordAbsent)

    def test_a_record_of_another_rule_version_reads_as_absent(self, tmp_path: Path) -> None:
        write_landings(tmp_path, LandingsRecord({'c1': LandingPlaces('c0', 'c1', added=(PLACE_M,), removed=())}))
        path = landings_path(tmp_path)
        path.write_text(json.dumps({**json.loads(path.read_text()), 'rule_version': RULE_VERSION - 1}))

        assert isinstance(read_landings(tmp_path), RecordAbsent)

    def test_a_malformed_record_reads_as_absent_naming_the_file(self, tmp_path: Path) -> None:
        path = landings_path(tmp_path)
        path.parent.mkdir(parents=True)
        path.write_text('{"format": 1}')

        found = read_landings(tmp_path)

        assert isinstance(found, RecordAbsent)
        assert str(path) in found.reason


class TestAdvance:
    def test_each_call_computes_at_most_the_limit_and_the_next_only_what_is_left(
        self, repo: FixtureRepo, tmp_path: Path,
    ) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        one = repo.commit_on_main({'pkg/m.py': DYNAMIC}, 'one')
        two = repo.commit_on_main({'a.txt': '1'}, 'two')
        three = repo.commit_on_main({'pkg/m.py': PLAIN}, 'three')
        main = tmp_path / 'main'
        git = GitCli(repo.checkout)

        first = advance_landings(git, _parts(tmp_path), main, base, three, limit=2, now=NOW, budget=RunBudget.unbounded())
        second = advance_landings(git, _parts(tmp_path), main, base, three, limit=2, now=NOW, budget=RunBudget.unbounded())
        third = advance_landings(git, _parts(tmp_path), main, base, three, limit=2, now=NOW, budget=RunBudget.unbounded())

        assert (first.computed, first.remaining) == (2, 1)
        assert (second.computed, second.remaining) == (1, 0)
        assert (third.computed, third.remaining) == (0, 0)
        stored = read_landings(main)
        assert isinstance(stored, LandingsRecord)
        assert stored.landings == {
            one: LandingPlaces(base, one, added=(PLACE_M,), removed=()),
            two: LandingPlaces(one, two, added=(), removed=()),
            three: LandingPlaces(two, three, added=(), removed=(PLACE_M,)),
        }

    @pytest.mark.defect('review:13330:ea5bc213446c')
    def test_a_later_head_drops_the_landings_before_it_from_the_record(self, repo: FixtureRepo, tmp_path: Path) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        repo.commit_on_main({'a.txt': '1'}, 'one')
        two = repo.commit_on_main({'a.txt': '2'}, 'two')
        three = repo.commit_on_main({'a.txt': '3'}, 'three')
        main = tmp_path / 'main'
        git = GitCli(repo.checkout)
        advance_landings(git, _parts(tmp_path), main, base, three, limit=5, now=NOW, budget=RunBudget.unbounded())

        later = advance_landings(git, _parts(tmp_path), main, two, three, limit=5, now=NOW, budget=RunBudget.unbounded())

        assert (later.computed, later.remaining) == (0, 0)
        stored = read_landings(main)
        assert isinstance(stored, LandingsRecord)
        assert set(stored.landings) == {three}

    def test_a_head_off_the_line_computes_nothing_and_says_so(self, repo: FixtureRepo, tmp_path: Path) -> None:
        tip = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        side = commit(repo.lane, 'side', {'side.txt': 'x'})

        found = advance_landings(
            GitCli(repo.checkout), _parts(tmp_path), tmp_path / 'main', side, tip, limit=5, now=NOW,
            budget=RunBudget.unbounded(),
        )

        assert found.computed == 0
        assert isinstance(found.line, NotOnLine)

    def test_a_spent_budget_computes_no_landing_and_leaves_the_record_unwritten(
        self, repo: FixtureRepo, tmp_path: Path,
    ) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        repo.commit_on_main({'a.txt': '1'}, 'one')
        two = repo.commit_on_main({'a.txt': '2'}, 'two')
        main = tmp_path / 'main'

        found = advance_landings(
            GitCli(repo.checkout), _parts(tmp_path), main, base, two, limit=5, now=NOW, budget=spent_budget(),
        )

        assert (found.computed, found.remaining) == (0, 2)
        assert not landings_path(main).exists()

    def test_a_budget_spent_part_way_keeps_the_landings_computed_before_it(
        self, repo: FixtureRepo, tmp_path: Path,
    ) -> None:
        base = repo.commit_on_main({'pkg/m.py': PLAIN}, 'base')
        one = repo.commit_on_main({'a.txt': '1'}, 'one')
        two = repo.commit_on_main({'a.txt': '2'}, 'two')
        main = tmp_path / 'main'
        watched = _DiffWatchingGit(GitCli(repo.checkout))

        found = advance_landings(
            watched, _parts(tmp_path), main, base, two, limit=5, now=NOW,
            budget=budget_spent_once(lambda: bool(watched.diffed)),
        )

        assert (found.computed, found.remaining) == (1, 1)
        stored = read_landings(main)
        assert isinstance(stored, LandingsRecord)
        assert stored.landings == {one: LandingPlaces(base, one, added=(), removed=())}
