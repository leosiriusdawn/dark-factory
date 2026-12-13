"""Table 1 of the stage-1 report: each site at which tests made an access of class DEFECT (A7.3, A7.4).

A row is selected by its access's row of A7.3 alone, so df_access_classes stays the one table of classes.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from df_access_classes import Access, AccessClass, Connection, PathAccess, Row, UnixSocket
from df_observation_file import ChildObservation, FunctionId, ModuleOwner, PackageOwner, Site

from orchestrator.verify_cache.audit_nodes import PytestNode
from orchestrator.verify_cache.defect_filing import (
    ChildReadSite,
    CodeSite,
    DefectRow,
    DefectSite,
    DefectTable,
)
from orchestrator.verify_cache.observation_store import TestRef
from orchestrator.verify_cache.stage1.passes import ChargedWork, ReadPasses, seconds_by_test, works

#: How many accesses a filed row's statement lists before it counts the rest.
STATEMENT_ACCESSES = 10
_UNKNOWN_PROGRAM = 'unknown-program'


@dataclass(frozen=True)
class LibraryPackage:
    """A site in a library package, which has no repository anchor to file at (contract §13)."""

    name: str


@dataclass(frozen=True)
class UnanchorableChildRead:
    """A file a child reads whose site F1 cannot write as an anchor, with F1's refusal."""

    program: str
    path: str
    refusal: str


TableSite = DefectSite | LibraryPackage | UnanchorableChildRead


@dataclass(frozen=True)
class DefectAccess:
    """One access of class DEFECT and the row of A7.3 it was classified under."""

    access: Access
    row: Row

    def described(self) -> str:
        match self.access:
            case PathAccess(path=path, kind=kind):
                return f'{kind.value} {path} ({self.row.name})'
            case Connection(host=host, port=port):
                return f'connection to {host}:{port} ({self.row.name})'
            case UnixSocket(path=None):
                return f'abstract or unnamed unix socket ({self.row.name})'
            case UnixSocket(path=path):
                return f'unix socket {path} ({self.row.name})'


@dataclass(frozen=True)
class DefectsTableRow:
    """One site, the tests whose work reached it, their summed seconds, its defect accesses, and whether
    every one of them was at a path (a file's or a named unix socket's) under the user's home and outside
    the repository."""

    site: TableSite
    tests: frozenset[TestRef]
    seconds: float
    accesses: tuple[DefectAccess, ...]
    home_only: bool

    @property
    def unfileable_reason(self) -> str | None:
        match self.site:
            case LibraryPackage(name=name):
                return f'library package {name} has no repository anchor to file at (contract §13)'
            case UnanchorableChildRead(refusal=refusal):
                return f'F1 cannot write this child read as a site: {refusal}'
            case _ if not self.tests:
                return "no test was charged with this site's work (a collection-time load no test ran a function of)"
            case _:
                return None

    @property
    def site_text(self) -> str:
        match self.site:
            case LibraryPackage(name=name):
                return f'library package {name}'
            case UnanchorableChildRead(program=program, path=path):
                return f'child {program} reading {path}'
            case CodeSite() | ChildReadSite():
                return self.site.anchor

    @property
    def fileable(self) -> bool:
        return self.unfileable_reason is None

    def to_defect_row(self, hold: str | None) -> DefectRow:
        reason = self.unfileable_reason
        if reason is not None or not isinstance(self.site, CodeSite | ChildReadSite):
            raise ValueError(f'a row at {self.site_text} is not fileable: {reason}')
        return DefectRow(
            site=self.site,
            table=DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT,
            tests=tuple(str(PytestNode(test.module, test.test)) for test in sorted(self.tests)),
            seconds=self.seconds,
            statement=self._statement(),
            hold=hold,
        )

    def _statement(self) -> str:
        listed = [access.described() for access in self.accesses[:STATEMENT_ACCESSES]]
        more = len(self.accesses) - len(listed)
        tail = [f'and {more} more'] if more else []
        return 'The tests reaching this site made accesses of class defect: ' + '; '.join([*listed, *tail])


@dataclass(frozen=True)
class _Paths:
    """Where the report's tree, its main checkout and the user's home are, to write a child read's site and
    to tell a path the home switch removes. The tree and the main checkout may sit under home, so they win.
    A child's program is anchored by whether it is tracked, not by where it lies (contract §13)."""

    tree: PurePosixPath
    main_checkout: PurePosixPath
    home: PurePosixPath

    def program(self, program: str | None, child: ChildObservation, tracked: frozenset[PurePosixPath]) -> str:
        """*program* repo-relative when it is a tracked file of the tree, its file name otherwise."""
        text = program or (child.command[0] if child.command else _UNKNOWN_PROGRAM)
        path = PurePosixPath(text)
        if path in tracked and path.is_relative_to(self.tree):
            return str(path.relative_to(self.tree))
        return path.name or _UNKNOWN_PROGRAM

    def read_path(self, path: PurePosixPath) -> str:
        """A read path repo-relative inside the tree or the main checkout (either root itself is '.'),
        '~/...' elsewhere under home, absolute otherwise: the same on every host and lane."""
        for root in (self.tree, self.main_checkout):
            if path.is_relative_to(root):
                return str(path.relative_to(root))
        if path.is_relative_to(self.home):
            return str(PurePosixPath('~') / path.relative_to(self.home))
        return str(path)

    def is_home_only(self, access: Access) -> bool:
        match access:
            case PathAccess(path=path) | UnixSocket(path=PurePosixPath() as path):
                in_repository = path.is_relative_to(self.tree) or path.is_relative_to(self.main_checkout)
                return path.is_relative_to(self.home) and not in_repository
            case Connection() | UnixSocket():
                return False


def defects_table(read: ReadPasses, *, tree: Path, home: Path, main_checkout: Path) -> tuple[DefectsTableRow, ...]:
    """Table 1 of *read*'s tables pass: one row per site, largest summed seconds first."""
    paths = _Paths(PurePosixPath(tree), PurePosixPath(main_checkout), PurePosixPath(home))
    tests: defaultdict[TableSite, set[TestRef]] = defaultdict(set)
    accesses: defaultdict[TableSite, dict[DefectAccess, None]] = defaultdict(dict)
    seconds: dict[TestRef, float] = {}
    for module in read.modules:
        seconds.update(seconds_by_test(module))
        for work in works(module):
            for site, access in _sited_defects(work, paths):
                tests[site].update(work.tests)
                accesses[site][access] = None
    rows = (_row(site, frozenset(tests[site]), tuple(found), seconds, paths) for site, found in accesses.items())
    return tuple(sorted(rows, key=lambda row: (-row.seconds, row.site_text)))


def _row(
    site: TableSite,
    tests: frozenset[TestRef],
    found: tuple[DefectAccess, ...],
    seconds: Mapping[TestRef, float],
    paths: _Paths,
) -> DefectsTableRow:
    home_only = all(paths.is_home_only(item.access) for item in found)
    return DefectsTableRow(site, tests, sum(seconds.get(test, 0.0) for test in tests), found, home_only)


def _sited_defects(work: ChargedWork, paths: _Paths) -> Iterator[tuple[TableSite, DefectAccess]]:
    for observed in work.accesses:
        if _is_defect(observed.row) and observed.site is not None:
            assert observed.row is not None
            yield _anchor(observed.site), DefectAccess(observed.access, observed.row)
    for child in work.children:
        tracked = _tracked_files(child)
        for child_access in child.accesses:
            if not _is_defect(child_access.row):
                continue
            assert child_access.row is not None
            access = child_access.access
            if isinstance(access, PathAccess):
                site = _child_read_site(paths.program(child_access.program, child, tracked), paths.read_path(access.path))
                yield site, DefectAccess(access, child_access.row)
            elif child.site is not None:
                yield _anchor(child.site), DefectAccess(access, child_access.row)


def _tracked_files(child: ChildObservation) -> frozenset[PurePosixPath]:
    """The paths *child* accessed that the observed pass classified as tracked files, its execs among them."""
    return frozenset(
        item.access.path
        for item in child.accesses
        if isinstance(item.access, PathAccess) and item.row is Row.TRACKED_FILE
    )


def _child_read_site(program: str, path: str) -> ChildReadSite | UnanchorableChildRead:
    try:
        return ChildReadSite(program, path)
    except ValueError as exc:
        return UnanchorableChildRead(program, path, str(exc))


def _is_defect(row: Row | None) -> bool:
    return row is not None and row.access_class is AccessClass.DEFECT


def _anchor(site: Site) -> DefectSite | LibraryPackage:
    match site:
        case FunctionId(path=path, qualname=qualname):
            return CodeSite(f'{path}::{qualname}')
        case ModuleOwner(path=path):
            return CodeSite(path)
        case PackageOwner(name=name):
            return LibraryPackage(name)
