"""Production's landed test files, their pytest ids, and blinded trees (evals/landed_test_trees.py).

Driven over a real git repo built by ``_landed_test_rig.py``.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _landed_test_rig import (
    CANDIDATE,
    CANDIDATE_CELL,
    CANDIDATE_MESSAGE,
    CANDIDATE_MODEL,
    CONFTEST_PATH,
    HELPER,
    HELPER_PATH,
    LANDED_CONFTEST,
    PRODUCTION_TEST,
    RIG_DIR,
    TEST_PATH,
    LandedRig,
    advance_main,
    build_landed_rig,
    committed_bytes,
    git,
    land_task,
)

from orchestrator.evals.landed_test_trees import (
    BLINDED_AUTHOR_EMAIL,
    BLINDED_AUTHOR_NAME,
    BLINDED_MESSAGE,
    landed_test_files,
    materialise_blinded_tree,
    node_ids_in,
    release_blinded_tree,
)

pytestmark = pytest.mark.medium


@pytest.fixture
def rig(tmp_path: Path) -> LandedRig:
    return build_landed_rig(tmp_path / RIG_DIR)


def _tree_files(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob('*'))
        if path.is_file() and '.git' not in path.relative_to(root).parts
    }


def _committed_files(repo: Path, sha: str) -> dict[str, bytes]:
    paths = git(repo, 'ls-tree', '-r', '--name-only', sha).splitlines()
    return {path: committed_bytes(repo, sha, path) for path in paths}


@pytest.mark.asyncio
class TestLandedTestFiles:
    async def test_the_overlay_is_the_test_support_files_production_landed(self, rig: LandedRig):
        landed = await landed_test_files(rig.root, rig.reference_sha)

        assert dict(landed.overlay) == {
            TEST_PATH: PRODUCTION_TEST.encode(),
            HELPER_PATH: HELPER.encode(),
            CONFTEST_PATH: LANDED_CONFTEST.encode(),
        }
        assert landed.tests == (TEST_PATH,)
        assert landed.unsupported == ()

    async def test_the_landed_change_is_the_first_parent_diff_without_deletions_and_with_renames_as_added(
        self, rig: LandedRig,
    ):
        renamed = 'pkg/tests/test_calc_renamed.py'
        branch_point = rig.reference_sha
        advance_main(rig.root, {'pkg/tests/test_unrelated.py': 'def test_u():\n    pass\n'}, 'unrelated')
        second = land_task(
            rig.root, '4343', branch_point,
            {
                HELPER_PATH: None,
                TEST_PATH: None,
                renamed: PRODUCTION_TEST,
                'web/src/calc.test.ts': "test('mul', () => {})\n",
                'pkg/calc.py': 'def add(a, b):\n    return a + b\n',
            },
        )

        landed = await landed_test_files(rig.root, second)

        assert dict(landed.overlay) == {renamed: PRODUCTION_TEST.encode()}
        assert landed.tests == (renamed,)
        assert landed.unsupported == ('web/src/calc.test.ts',)

    async def test_an_unknown_sha_raises_naming_the_git_command(self, rig: LandedRig):
        with pytest.raises(RuntimeError, match='git diff'):
            await landed_test_files(rig.root, '0' * 40)


_IDS_SOURCE = '''\
import pytest


def helper():
    pass


def test_top():
    def test_nested():
        pass


async def test_async():
    pass


class TestBox:
    def test_method(self):
        pass

    async def test_async_method(self):
        pass

    def helper(self):
        pass


class TestWithInit:
    def __init__(self):
        pass

    def test_never(self):
        pass


class Helper:
    def test_not_collected(self):
        pass


@pytest.mark.parametrize('x', [1, 2])
def test_param(x):
    pass
'''


class TestNodeIdsIn:
    def test_pytest_functions_and_test_class_methods_in_source_order(self):
        found = node_ids_in('pkg/tests/test_x.py', _IDS_SOURCE)

        assert found.ids == (
            'pkg/tests/test_x.py::test_top',
            'pkg/tests/test_x.py::test_async',
            'pkg/tests/test_x.py::TestBox::test_method',
            'pkg/tests/test_x.py::TestBox::test_async_method',
            'pkg/tests/test_x.py::test_param',
        )
        assert found.parse_error is None

    def test_an_unparseable_source_has_no_ids_and_says_why(self):
        found = node_ids_in('pkg/tests/test_x.py', 'def test_x(:\n    pass\n')

        assert found.ids == ()
        assert found.parse_error


@pytest.mark.asyncio
class TestBlindedTree:
    async def test_the_tree_is_the_tip_with_production_tests_overlaid(self, rig: LandedRig, tmp_path: Path):
        landed = await landed_test_files(rig.root, rig.reference_sha)
        scratch = tmp_path / 'scratch'

        tree = await materialise_blinded_tree(rig.root, rig.candidate_tip, landed.overlay, scratch)

        expected = {**_committed_files(rig.root, rig.candidate_tip), **landed.overlay}
        assert _tree_files(tree) == expected
        assert (tree / TEST_PATH).read_bytes() == PRODUCTION_TEST.encode()

    async def test_the_tree_shows_one_neutral_commit_and_no_arm_identity(self, rig: LandedRig, tmp_path: Path):
        landed = await landed_test_files(rig.root, rig.reference_sha)

        tree = await materialise_blinded_tree(rig.root, rig.candidate_tip, landed.overlay, tmp_path / 'scratch')

        assert git(tree, 'rev-list', '--all', '--count') == '1'
        assert git(tree, 'log', '--format=%an|%ae|%cn|%ce') == (
            f'{BLINDED_AUTHOR_NAME}|{BLINDED_AUTHOR_EMAIL}|{BLINDED_AUTHOR_NAME}|{BLINDED_AUTHOR_EMAIL}'
        )
        assert git(tree, 'log', '--format=%B') == BLINDED_MESSAGE.strip()
        history = git(tree, 'log', '--all', '--format=%H%n%an%n%ae%n%cn%n%ce%n%B')
        refs = git(tree, 'for-each-ref', '--format=%(refname)')
        visible = [history, refs, str(tree), *(blob.decode() for blob in _tree_files(tree).values())]
        for secret in (CANDIDATE_MESSAGE.splitlines()[0], CANDIDATE_MODEL, CANDIDATE_CELL, CANDIDATE):
            assert not any(secret in text for text in visible), secret

    async def test_release_leaves_nothing_under_the_scratch_root(self, rig: LandedRig, tmp_path: Path):
        scratch = tmp_path / 'scratch'
        tree = await materialise_blinded_tree(rig.root, rig.control_tip, {}, scratch)

        await release_blinded_tree(tree)

        assert list(scratch.iterdir()) == []

    async def test_an_unknown_sha_raises_naming_the_git_command_and_leaves_nothing(
        self, rig: LandedRig, tmp_path: Path,
    ):
        scratch = tmp_path / 'scratch'

        with pytest.raises(RuntimeError, match='git archive'):
            await materialise_blinded_tree(rig.root, '0' * 40, {}, scratch)

        assert not scratch.exists() or list(scratch.iterdir()) == []
