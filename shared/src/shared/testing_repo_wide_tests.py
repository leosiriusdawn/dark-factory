"""Which test modules read the repository beyond their own imports, whether each is a guard-family member, and whether each tree-walker carries a sweep ceiling.

A REPO-WIDE test module is one that walks the tree, shells out to git, anchors
on the repo root, or names a committed doc or config file.  Such a module's
outcome can change on a diff that touches nothing it imports, so task-role
verify must run it on every production diff in its leg.  That is what
membership of the whole-tree guard family buys
(``shared/src/shared/whole_tree_guard_family.py``).  The census here fails every
repo-wide test module that is not a member.  It also fails every
:attr:`RepoWideSignal.TREE_WALK` module whose timeout is not spelled through a
registered SPELLED_THROUGH ceiling anchor (:func:`sweep_ceiling_constants`),
because enrolment sets no timeout and a sweep would otherwise run at the
ordinary default.

PROVENANCE.  The signature is the "sig09" one from the test-selection seat M2
of plans/portfolio-review-2026-11-01 (§2.1), adapted from a text regex to the
AST, so a mention in prose does not count: a comment, a docstring, an assert
message, or the value of a :data:`PROSE_KEYWORDS` keyword.

THE DETECTOR IS A FLOOR.  It sees only what a module spells itself: a tree read
behind a helper imported from elsewhere is not seen.

orchestrator/tests keeps its own narrower detector,
``orchestrator/tests/test_whole_tree_scan_timeout_guard.py::_scans_whole_tree_py``.
Its whole-tree glob rule is a subset of :attr:`RepoWideSignal.TREE_WALK`'s.

Pure stdlib plus shared leaves and pytest-free, like every ``shared.testing_*``
module, and registered as such in ``shared/tests/test_pure_stdlib_leaves.py``.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path, PurePosixPath
from typing import NamedTuple

from shared.testing_ceiling_anchors import PopulationKind, registered_anchors
from shared.testing_timeout_markers import (
    SiteKind,
    TreeScan,
    scan_python_tree,
    timeout_marker_sites,
)
from shared.whole_tree_guard_family import WHOLE_TREE_GUARD_MARKER, is_whole_tree_guard_ast

__all__ = [
    'COMMITTED_CONFIG_NAMES',
    'COMMITTED_DOC_NAMES',
    'PROSE_KEYWORDS',
    'RepoWideFloors',
    'RepoWideModule',
    'RepoWideSignal',
    'RepoWideVerdict',
    'judge_repo_wide_family',
    'repo_wide_signals',
    'sweep_ceiling_constants',
]


class RepoWideSignal(StrEnum):
    """One way a test module reaches past its imports into the repository."""

    TREE_WALK = 'tree-walk'
    GIT_SUBPROCESS = 'git-subprocess'
    REPO_ANCHOR = 'repo-anchor'
    COMMITTED_DOC_NAME = 'committed-doc-name'
    COMMITTED_CONFIG_NAME = 'committed-config-name'


#: Substrings of a string constant that name a committed document.
COMMITTED_DOC_NAMES = (
    'CONTRIBUTING.md', 'CLAUDE.md', 'ARCHITECTURE.md', 'OPERATIONS.md', 'README',
    'codebook', 'design-invariants', 'code-quality',
)

#: Substrings of a string constant that name a committed config or unit file.
COMMITTED_CONFIG_NAMES = (
    'dark-factory-orchestrator.yaml', 'defaults.yaml', 'orchestrator.yaml',
    'capability-manifest', '.service', 'systemd',
)

#: Keywords whose value is a message to a reader, like ``pytest.raises(match=...)``.
PROSE_KEYWORDS = ('match', 'msg', 'reason')

_REPO_ANCHOR_NAME = re.compile(r'_*(PROJECT_ROOT|REPO_ROOT)')


def _vocabulary_pattern(names: tuple[str, ...]) -> re.Pattern[str]:
    """Any of *names* as a substring; a name opening with '.' is an extension, so it must also end the word.

    Without that, ``.service`` would match every ``pkg.services.module`` path.
    """
    return re.compile('|'.join(
        re.escape(name) + (r'(?!\w)' if name.startswith('.') else '') for name in names
    ))


_COMMITTED_DOC_NAME = _vocabulary_pattern(COMMITTED_DOC_NAMES)
_COMMITTED_CONFIG_NAME = _vocabulary_pattern(COMMITTED_CONFIG_NAMES)
_GIT_LS_FILES = 'ls-files'


def _docstring(owner: ast.AST) -> ast.Constant | None:
    if not isinstance(owner, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
        return None
    first = owner.body[0] if owner.body else None
    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
        return first.value if isinstance(first.value.value, str) else None
    return None


def _prose_roots(tree: ast.Module) -> Iterator[ast.AST]:
    for node in ast.walk(tree):
        docstring = _docstring(node)
        if docstring is not None:
            yield docstring
        if isinstance(node, ast.Assert) and node.msg is not None:
            yield node.msg
        if isinstance(node, ast.keyword) and node.arg in PROSE_KEYWORDS:
            yield node.value


def _prose_nodes(tree: ast.Module) -> set[int]:
    return {id(node) for root in _prose_roots(tree) for node in ast.walk(root)}


def _is_str_constant(node: ast.AST, value: str) -> bool:
    return isinstance(node, ast.Constant) and node.value == value


def _is_whole_tree_glob(pattern: ast.expr) -> bool:
    if not (isinstance(pattern, ast.Constant) and isinstance(pattern.value, str)):
        return False
    text = pattern.value
    return '**' in text or ('*' in text and text.endswith('.py'))


def _leads_with_git(nodes: list[ast.expr]) -> bool:
    return bool(nodes) and _is_str_constant(nodes[0], 'git')


def _is_tree_walk_call(node: ast.Call) -> bool:
    func = node.func
    if not isinstance(func, ast.Attribute):
        return False
    if func.attr == 'glob':
        return bool(node.args) and _is_whole_tree_glob(node.args[0])
    is_os_walk = func.attr == 'walk' and isinstance(func.value, ast.Name) and func.value.id == 'os'
    return func.attr == 'rglob' or is_os_walk


def _string_signals(text: str) -> Iterator[RepoWideSignal]:
    if text == _GIT_LS_FILES:
        yield RepoWideSignal.TREE_WALK
    if _COMMITTED_DOC_NAME.search(text):
        yield RepoWideSignal.COMMITTED_DOC_NAME
    if _COMMITTED_CONFIG_NAME.search(text):
        yield RepoWideSignal.COMMITTED_CONFIG_NAME


def _identifier(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


def _node_signals(node: ast.AST) -> Iterator[RepoWideSignal]:
    if isinstance(node, ast.Call):
        if _is_tree_walk_call(node):
            yield RepoWideSignal.TREE_WALK
        if _leads_with_git(node.args):
            yield RepoWideSignal.GIT_SUBPROCESS
    elif isinstance(node, ast.List | ast.Tuple) and _leads_with_git(node.elts):
        yield RepoWideSignal.GIT_SUBPROCESS
    elif (
        isinstance(node, ast.Subscript)
        and isinstance(node.value, ast.Attribute)
        and node.value.attr == 'parents'
    ):
        yield RepoWideSignal.REPO_ANCHOR
    identifier = _identifier(node)
    if identifier is not None and _REPO_ANCHOR_NAME.fullmatch(identifier):
        yield RepoWideSignal.REPO_ANCHOR


def repo_wide_signals(tree: ast.Module) -> frozenset[RepoWideSignal]:
    """Every :class:`RepoWideSignal` the module *tree* spells, strings in prose excluded."""
    prose = _prose_nodes(tree)
    signals: set[RepoWideSignal] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if id(node) not in prose:
                signals.update(_string_signals(node.value))
            continue
        signals.update(_node_signals(node))
    return frozenset(signals)


class RepoWideModule(NamedTuple):
    """One collectable repo-wide test module: its path relative to the scanned root, its signals, its membership."""

    module: str
    signals: frozenset[RepoWideSignal]
    is_member: bool
    carries_a_sweep_ceiling: bool = False


@dataclass(frozen=True)
class RepoWideFloors:
    """One package's anti-vacuity floors: set BELOW its measured counts, never equal to them.

    ``test_files`` catches a sweep that stopped reading files;
    ``repo_wide_modules`` catches a detector that stopped matching.
    """

    test_files: int
    repo_wide_modules: int


@dataclass(frozen=True)
class RepoWideVerdict:
    """One package's census, judged once by :func:`judge_repo_wide_family`.

    ``examined`` and ``unreadable`` are the sweep's own counters, as
    ``shared.testing_timeout_markers.TreeScan`` defines them.  Each
    ``*_failure`` is the text its check prints, or None when it passes.
    """

    examined: int
    unreadable: tuple[str, ...]
    repo_wide: tuple[RepoWideModule, ...]
    offenders: tuple[RepoWideModule, ...]
    offender_failure: str | None
    census_failure: str | None
    unceilinged_sweepers: tuple[RepoWideModule, ...]
    sweep_ceiling_failure: str | None


def _is_collectable_test_module(module: str) -> bool:
    name = PurePosixPath(module).name
    return name.startswith('test_') or name.endswith('_test.py')


_CEILING_SITE_KINDS = frozenset({SiteKind.MODULE_PYTESTMARK, SiteKind.CLASS_DECORATOR, SiteKind.CLASS_PYTESTMARK})


def sweep_ceiling_constants() -> frozenset[str]:
    """The constant names of every registered SPELLED_THROUGH ceiling anchor: the sanctioned sweep ceilings."""
    return frozenset(
        anchor.population.constant
        for anchor in registered_anchors()
        if anchor.population.kind is PopulationKind.SPELLED_THROUGH and anchor.population.constant
    )


def _carries_a_sweep_ceiling(tree: ast.Module, constants: frozenset[str]) -> bool:
    return any(
        site.kind in _CEILING_SITE_KINDS and site.constant in constants
        for site in timeout_marker_sites(tree, {})
    )


def _repo_wide_modules(constants: frozenset[str]) -> Callable[[str, ast.Module], Iterator[RepoWideModule]]:
    def extract(module: str, tree: ast.Module) -> Iterator[RepoWideModule]:
        if not _is_collectable_test_module(module):
            return
        signals = repo_wide_signals(tree)
        if signals:
            yield RepoWideModule(
                module, signals, is_whole_tree_guard_ast(tree), _carries_a_sweep_ceiling(tree, constants),
            )

    return extract


def judge_repo_wide_family(root: Path, floors: RepoWideFloors) -> RepoWideVerdict:
    """Judge every collectable test module under *root*: each repo-wide one must be a guard-family member, and each tree-walker must carry a sweep ceiling.

    One read and parse per file, through
    ``shared.testing_timeout_markers.scan_python_tree``.  The check that asserts
    an ABSENCE -- no offender -- fails with the census text when the sweep
    read fewer files than the floor, because the absence would then prove
    nothing.
    """
    constants = sweep_ceiling_constants()
    scan = scan_python_tree(root, _repo_wide_modules(constants))
    offenders = tuple(module for module in scan.items if not module.is_member)
    unceilinged = tuple(
        module
        for module in scan.items
        if RepoWideSignal.TREE_WALK in module.signals and not module.carries_a_sweep_ceiling
    )
    census_failure = _census_failure(scan, floors)
    unread = census_failure if scan.examined < floors.test_files else None
    return RepoWideVerdict(
        examined=scan.examined,
        unreadable=scan.unreadable,
        repo_wide=scan.items,
        offenders=offenders,
        offender_failure=unread or _offender_failure(scan.root, offenders),
        census_failure=census_failure,
        unceilinged_sweepers=unceilinged,
        sweep_ceiling_failure=unread or _sweep_ceiling_failure(scan.root, unceilinged, constants),
    )


def _sweep_ceiling_failure(
    root: Path, unceilinged: tuple[RepoWideModule, ...], constants: frozenset[str],
) -> str | None:
    if not unceilinged:
        return None
    listing = '\n  '.join(module.module for module in unceilinged)
    return (
        f'{len(unceilinged)} test module(s) under {root} walk a tree '
        f'[{RepoWideSignal.TREE_WALK}] without a registered sweep ceiling. Enrolment in '
        'the whole-tree guard family sets no timeout, so such a module would run at the '
        'ordinary default. Bind a timeout spelled through one of the registered sweep '
        f'ceilings ({", ".join(sorted(constants))}) at module level, or on the class '
        'holding the sweep, e.g.\n\n'
        '    pytestmark = [pytest.mark.whole_tree_guard, '
        'pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]\n\n'
        'Spell it through the name: a literal at the same value is not counted. The '
        'ceilings and their measurements: '
        'shared/src/shared/testing_ceiling_anchors.py::registered_anchors.'
        f'\n\nOffending modules:\n  {listing}'
    )


def _census_failure(scan: TreeScan[RepoWideModule], floors: RepoWideFloors) -> str | None:
    if scan.examined >= floors.test_files and len(scan.items) >= floors.repo_wide_modules:
        return None
    return (
        f'the sweep under {scan.root} examined {scan.examined} .py files '
        f'(floor {floors.test_files}; {len(scan.unreadable)} unreadable: '
        f'{sorted(scan.unreadable)}) and found {len(scan.items)} repo-wide test '
        f'module(s) (floor {floors.repo_wide_modules}). Below either floor the '
        'sweep or the detector is broken, and the guard would pass vacuously '
        'rather than because every repo-wide module is marked. Check the '
        'detector against shared/tests/test_testing_repo_wide_tests.py.'
    )


def _offender_failure(root: Path, offenders: tuple[RepoWideModule, ...]) -> str | None:
    if not offenders:
        return None
    listing = '\n  '.join(
        f'{offender.module} [{", ".join(sorted(offender.signals))}]' for offender in offenders
    )
    return (
        f'{len(offenders)} repo-wide test module(s) under {root} are not members '
        'of the whole-tree guard family. Each spells a sign, bracketed below, of '
        'reading the repository beyond its own imports, so task-role verify must '
        'run it on every production diff in its leg, and it runs only the family. '
        'Add, at module level:\n\n'
        f'    pytestmark = pytest.mark.{WHOLE_TREE_GUARD_MARKER}\n\n'
        'or put that marker first in an existing pytestmark list. Enrolment sets '
        'no timeout: the marker only admits the module to the family. Rationale: '
        'shared/src/shared/whole_tree_guard_family.py.'
        f'\n\nOffending modules [signals]:\n  {listing}'
    )
