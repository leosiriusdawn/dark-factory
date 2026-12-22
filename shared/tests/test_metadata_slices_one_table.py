"""Every process validates task metadata against one slice table: ``metadata-slices-one-table``.

The design invariant of
``plans/review-all-s10-task-write-contract-metadata-modes-success-signal-and-registry-prd.md``
(§"Design invariant (θ performs the lockstep edit)", boundary row 19).
``shared/src/shared/task_metadata.py::SLICES`` is the one static table, built by
``::slice_table``; ``::registered_slices`` is its read view.  Before it, each
slice was registered into a module-level dict by a function that other modules
called at import, so the set a process validated depended on what it happened
to import.  This guard has two halves.

The AST half scans every top-level ``*/src`` tree for a write to a module-level
binding of ``shared.task_metadata``: a subscript store or delete, a mapping
mutator call, an augmented assignment, or a rebind or delete of the attribute
through a module alias.  It also flags a function of ``shared.task_metadata``
itself that writes to one of its own module-level names, a registrar; the
module's own module-scope statements build its tables and are not findings.
The seeded fixture ``shared/tests/fixtures/metadata_slice_side_effect_registration.py``
pins both directions: each seeded write is found at its line and no control is.

The parity half starts a fresh ``python -I`` per entry module, binds this
checkout through ``scripts/_checkout.py``, imports the entry module first and
reads the table afterwards; each must agree with the in-process table.

There is no exemption list.
"""

from __future__ import annotations

import ast
import importlib.util
import json
import re
import sys
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest

from shared.task_metadata import SliceSpec, registered_slices
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from shared.testing_own_time import run_on_own_time

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

REPO_ROOT = Path(__file__).resolve().parents[2]
TARGET_MODULE = 'shared.task_metadata'
TARGET_FILE = REPO_ROOT / 'shared' / 'src' / 'shared' / 'task_metadata.py'
SEEDED_FIXTURE = REPO_ROOT / 'shared' / 'tests' / 'fixtures' / 'metadata_slice_side_effect_registration.py'
#: The module name the fixture is scanned as when it is not standing in for the target.
SEEDED_MODULE = 'fixtures.metadata_slice_side_effect_registration'
#: A seeded line ends in one of these markers, naming the shape the guard must report there.
_SEEDED_MARKER = re.compile(r'# seeded: (\w+)$')
_SEEDED_IN_TARGET_MARKER = re.compile(r'# seeded-in-target: (\w+)$')
#: The mapping methods that write to the mapping they are called on.
_MUTATOR_METHODS = ('update', 'setdefault', 'pop', 'popitem', 'clear', '__setitem__', '__delitem__')
#: Every write shape the guard reports; the fixture seeds each at least once.
_SHAPES: tuple[str, ...] = ('setitem', 'delitem', *_MUTATOR_METHODS, 'augassign', 'rebind', 'unbind')

#: The packages the PRD names; the glob must reach every one, or the scan proves nothing.
_REQUIRED_SRC_TREES = frozenset({'dashboard/src', 'fused-memory/src', 'orchestrator/src', 'shared/src'})

#: The entry modules a process starts through; each must see the same table.
ENTRY_MODULES = (
    'shared.task_metadata',
    'fused_memory.backends.sqlite_task_backend',
    'orchestrator.scheduler',
    'orchestrator.cli',
    'dashboard.app',
    'fused_memory.server.tools',
)


@dataclass(frozen=True, order=True)
class Finding:
    """One write to a module-level binding of shared.task_metadata: where, and which shape."""

    path: str
    line: int
    shape: str

    def __str__(self) -> str:
        return f'{self.path}:{self.line} [{self.shape}]'


@dataclass(frozen=True)
class ScanResult:
    """A file's findings, and how many local names it binds to shared.task_metadata or its members."""

    findings: tuple[Finding, ...]
    resolved: int


_FUNCTION_NODES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


def _is_target_path(dotted: str) -> bool:
    return dotted == TARGET_MODULE or dotted.startswith(f'{TARGET_MODULE}.')


def _from_base(node: ast.ImportFrom, package: str) -> str | None:
    """The absolute module a ``from ... import`` reads from; ``None`` if it cannot resolve."""
    if node.level == 0:
        return node.module
    try:
        return importlib.util.resolve_name('.' * node.level + (node.module or ''), package)
    except (ImportError, ValueError):
        return None


def _import_bindings(tree: ast.Module, package: str) -> tuple[dict[str, str], int]:
    """Each name an import binds -> the dotted path it names, and how many reach the target."""
    bindings: dict[str, str] = {}
    resolved = 0
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                head = alias.name.partition('.')[0]
                bindings[alias.asname or head] = alias.name if alias.asname else head
                resolved += _is_target_path(alias.name)
        elif isinstance(node, ast.ImportFrom) and (base := _from_base(node, package)) is not None:
            for alias in node.names:
                if alias.name != '*':
                    bindings[alias.asname or alias.name] = f'{base}.{alias.name}'
                    resolved += _is_target_path(f'{base}.{alias.name}')
    return bindings, resolved


def _module_scope_names(tree: ast.Module) -> frozenset[str]:
    """The names the module's own top-level assignments bind: its tables, among others."""
    names: set[str] = set()
    for statement in tree.body:
        if isinstance(statement, ast.Assign):
            targets: list[ast.expr] = list(statement.targets)
        elif isinstance(statement, (ast.AnnAssign, ast.AugAssign)):
            targets = [statement.target]
        else:
            continue
        names.update(node.id for target in targets for node in ast.walk(target) if isinstance(node, ast.Name))
    return frozenset(names)


def _own_scope_nodes(function: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda) -> Iterator[ast.AST]:
    """Every node of *function*'s body, not descending into a nested function."""
    stack: list[ast.AST] = list(function.body) if isinstance(function.body, list) else [function.body]
    while stack:
        node = stack.pop()
        yield node
        if not isinstance(node, _FUNCTION_NODES):
            stack.extend(ast.iter_child_nodes(node))


def _function_locals(function: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda) -> frozenset[str]:
    """The names local to *function*: its parameters and stored names, less any it declares global.

    Comprehension variables count as locals too, an over-approximation that can only hide a write
    through a name no comprehension would shadow in practice.
    """
    arguments = function.args
    parameters = [*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs, arguments.vararg, arguments.kwarg]
    names = {parameter.arg for parameter in parameters if parameter is not None}
    declared: set[str] = set()
    for node in _own_scope_nodes(function):
        if isinstance(node, (ast.Global, ast.Nonlocal)):
            declared.update(node.names)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            names.add(node.id)
    return frozenset(names - declared)


class _WriteScan(ast.NodeVisitor):
    """Collects each ``(line, shape)`` at which a module writes to a binding of the target."""

    def __init__(self, bindings: dict[str, str], own_names: frozenset[str]) -> None:
        self._bindings = bindings
        self._own_names = own_names
        self._scopes: list[frozenset[str]] = []
        self.writes: list[tuple[int, str]] = []

    def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda) -> None:
        self._scopes.append(_function_locals(node))
        self.generic_visit(node)
        self._scopes.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = visit_Lambda = _visit_function

    def _path(self, node: ast.expr) -> str | None:
        """The dotted path *node* names, if it is reached through a module-level import or own name."""
        if isinstance(node, ast.Attribute):
            base = self._path(node.value)
            return None if base is None else f'{base}.{node.attr}'
        if not isinstance(node, ast.Name) or any(node.id in scope for scope in self._scopes):
            return None
        if node.id in self._bindings:
            return self._bindings[node.id]
        # The target's own names resolve only inside its functions: module scope builds the tables.
        return f'{TARGET_MODULE}.{node.id}' if self._scopes and node.id in self._own_names else None

    def _is_member(self, node: ast.expr) -> bool:
        path = self._path(node)
        return path is not None and path.startswith(f'{TARGET_MODULE}.') and path.count('.') == TARGET_MODULE.count('.') + 1

    def _is_module(self, node: ast.expr) -> bool:
        return self._path(node) == TARGET_MODULE

    def _store_shape(self, target: ast.expr, *, augmented: bool) -> str | None:
        if isinstance(target, ast.Subscript) and self._is_member(target.value):
            return 'setitem'
        if augmented:
            return 'augassign' if self._is_member(target) else None
        if isinstance(target, ast.Attribute) and self._is_module(target.value):
            return 'rebind'
        if isinstance(target, ast.Name) and self._scopes and target.id in self._own_names and self._is_member(target):
            return 'rebind'
        return None

    def _record_stores(self, targets: Iterable[ast.expr], *, augmented: bool = False) -> None:
        for target in targets:
            if isinstance(target, (ast.Tuple, ast.List)):
                self._record_stores(target.elts)
            elif isinstance(target, ast.Starred):
                self._record_stores([target.value])
            elif (shape := self._store_shape(target, augmented=augmented)) is not None:
                self.writes.append((target.lineno, shape))

    def visit_Assign(self, node: ast.Assign) -> None:
        self._record_stores(node.targets)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if node.value is not None:
            self._record_stores([node.target])
        self.generic_visit(node)

    def visit_AugAssign(self, node: ast.AugAssign) -> None:
        self._record_stores([node.target], augmented=True)
        self.generic_visit(node)

    def visit_Delete(self, node: ast.Delete) -> None:
        for target in node.targets:
            if isinstance(target, ast.Subscript) and self._is_member(target.value):
                self.writes.append((target.lineno, 'delitem'))
            elif isinstance(target, ast.Attribute) and self._is_module(target.value):
                self.writes.append((target.lineno, 'unbind'))
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr in _MUTATOR_METHODS and self._is_member(func.value):
            self.writes.append((node.lineno, func.attr))
        self.generic_visit(node)


def scan_source(source: str, *, path: Path, module: str) -> ScanResult:
    """Every write in *source*, the file at *path* imported as *module*, to a binding of the target."""
    tree = ast.parse(source, filename=str(path))
    package = module if path.name == '__init__.py' else module.rpartition('.')[0]
    bindings, resolved = _import_bindings(tree, package)
    own_names = _module_scope_names(tree) if module == TARGET_MODULE else frozenset()
    scan = _WriteScan(bindings, own_names)
    scan.visit(tree)
    relative = path.relative_to(REPO_ROOT).as_posix()
    findings = tuple(sorted(Finding(relative, line, shape) for line, shape in scan.writes))
    return ScanResult(findings, resolved + len(own_names))


@dataclass(frozen=True)
class ProbeResult:
    """What a fresh interpreter saw: the entry module's file, the table module's file, its table."""

    entry_file: str
    table_file: str
    slices: list[list[str]]


def fingerprint(slices: Mapping[str, SliceSpec]) -> list[list[str]]:
    """Each row of *slices* as ``[key, model module.qualname, cardinality]``, sorted."""
    return sorted(
        [key, f'{spec.model.__module__}.{spec.model.__qualname__}', spec.cardinality]
        for key, spec in slices.items()
    )


#: The child's own-time budget: a cold import of the heaviest entry module, with headroom.
_PROBE_BUDGET_S = 120.0
#: The child, run as ``python -I -c _PROBE <scripts dir> <entry> [extra sys.path entry...]``.
#: ``import _checkout`` puts this checkout's member src dirs first (S25 C1), the entry module is
#: imported FIRST, and only then is the table read, with the fingerprint helper's arithmetic
#: inline: the child cannot import this test module.
_PROBE = '''
import importlib
import json
import sys

sys.path.insert(0, sys.argv[1])
import _checkout

sys.path.extend(sys.argv[3:])
entry = importlib.import_module(sys.argv[2])

import shared.task_metadata as task_metadata

slices = sorted(
    [key, f'{spec.model.__module__}.{spec.model.__qualname__}', spec.cardinality]
    for key, spec in task_metadata.registered_slices().items()
)
print(json.dumps({'entry_file': entry.__file__, 'table_file': task_metadata.__file__, 'slices': slices}))
'''


def probe_slice_table(entry: str, *, extra_sys_path: Iterable[Path] = ()) -> ProbeResult:
    """The table a fresh ``python -I`` reads after importing *entry* first, bound to this checkout.

    A child that fails, such as a lane interpreter missing a member's dependency, fails the
    test naming *entry* and the child's stderr; it is never a skip.
    """
    command = [sys.executable, '-I', '-c', _PROBE, str(REPO_ROOT / 'scripts'), entry, *map(str, extra_sys_path)]
    result = run_on_own_time(command, budget=_PROBE_BUDGET_S)
    assert result.returncode == 0, (
        f'a fresh interpreter could not enter through {entry} (exit {result.returncode}):\n{result.stderr}'
    )
    report = json.loads(result.stdout.strip().splitlines()[-1])
    return ProbeResult(report['entry_file'], report['table_file'], report['slices'])


def src_trees() -> list[Path]:
    """Every top-level ``*/src`` directory of the checkout."""
    return sorted(path for path in REPO_ROOT.glob('*/src') if path.is_dir())


def module_name(path: Path, tree: Path) -> str:
    """The dotted name the file at *path* imports as, under its member's ``src`` *tree*."""
    parts = list(path.relative_to(tree).with_suffix('').parts)
    if parts[-1] == '__init__':
        parts.pop()
    return '.'.join(parts)


def _marked_lines(marker: re.Pattern[str]) -> list[Finding]:
    relative = SEEDED_FIXTURE.relative_to(REPO_ROOT).as_posix()
    return [
        Finding(relative, number, found.group(1))
        for number, line in enumerate(SEEDED_FIXTURE.read_text(encoding='utf-8').splitlines(), start=1)
        if (found := marker.search(line)) is not None
    ]


def _scan_fixture(module: str) -> list[Finding]:
    source = SEEDED_FIXTURE.read_text(encoding='utf-8')
    return list(scan_source(source, path=SEEDED_FIXTURE, module=module).findings)


def _src_files() -> Iterator[tuple[Path, str]]:
    for tree in src_trees():
        for path in sorted(tree.rglob('*.py')):
            yield path, module_name(path, tree)


def test_the_scan_flags_each_seeded_mutation_and_no_control():
    expected = _marked_lines(_SEEDED_MARKER)
    unseeded = sorted(set(_SHAPES) - {finding.shape for finding in expected})
    assert not unseeded, f'the fixture must seed every shape the guard reports; it seeds none of {unseeded}'

    found = _scan_fixture(SEEDED_MODULE)

    assert found == sorted(expected), (
        'scanning the seeded fixture must yield exactly its seeded writes, at their lines:\n'
        f'  expected: {[str(f) for f in sorted(expected)]}\n'
        f'  found:    {[str(f) for f in found]}'
    )


def test_a_function_of_shared_task_metadata_mutating_its_own_mapping_is_flagged():
    in_target = _marked_lines(_SEEDED_IN_TARGET_MARKER)
    assert in_target, 'the fixture must seed a registrar line marked "# seeded-in-target:"'
    expected = sorted(_marked_lines(_SEEDED_MARKER) + in_target)

    found = _scan_fixture(TARGET_MODULE)

    assert found == expected, (
        f'scanning the seeded fixture as {TARGET_MODULE} must also flag its registrar:\n'
        f'  expected: {[str(f) for f in expected]}\n'
        f'  found:    {[str(f) for f in found]}'
    )


def test_no_module_under_any_src_tree_mutates_a_shared_task_metadata_binding():
    reached = {tree.relative_to(REPO_ROOT).as_posix() for tree in src_trees()}
    assert reached >= _REQUIRED_SRC_TREES, (
        f'the */src glob under {REPO_ROOT} missed {sorted(_REQUIRED_SRC_TREES - reached)}; '
        'a scan that never reads them proves nothing'
    )

    findings: list[Finding] = []
    resolved = 0
    target_module_seen: str | None = None
    for path, module in _src_files():
        result = scan_source(path.read_text(encoding='utf-8'), path=path, module=module)
        findings.extend(result.findings)
        resolved += result.resolved
        if path == TARGET_FILE:
            target_module_seen = module

    assert not findings, (
        f'{len(findings)} write(s) to a module-level binding of {TARGET_MODULE} under */src. '
        'Declare a typed metadata slice as a row of shared.task_metadata.SLICES, the one '
        'table, with its model imported downward; never register one at import:\n'
        + '\n'.join(f'  {finding}' for finding in findings)
    )
    assert resolved > 0, f'no name under */src resolved to {TARGET_MODULE}: the scan is blind'
    assert target_module_seen == TARGET_MODULE, (
        f'{TARGET_FILE} was scanned as {target_module_seen!r}, not {TARGET_MODULE!r}, '
        'so its registrar branch never ran'
    )


@pytest.mark.parametrize('entry', ENTRY_MODULES, ids=ENTRY_MODULES)
def test_a_fresh_interpreter_entering_through_an_entry_module_validates_the_in_process_table(entry: str):
    probe = probe_slice_table(entry)

    assert Path(probe.table_file) == TARGET_FILE, (
        f'entering through {entry}, the child bound {probe.table_file}, not this checkout\'s '
        f'{TARGET_FILE}: scripts/_checkout.py did not put this checkout first'
    )
    assert Path(probe.entry_file).is_relative_to(REPO_ROOT), (
        f'entering through {entry}, the child imported it from {probe.entry_file}, outside {REPO_ROOT}'
    )
    assert probe.slices == fingerprint(registered_slices()), (
        f'a process entering through {entry} validates a different slice table than this one:\n'
        f'  child:      {probe.slices}\n'
        f'  in-process: {fingerprint(registered_slices())}'
    )


def test_the_probe_reads_the_table_after_its_entry_module_ran(tmp_path: Path):
    (tmp_path / 'seeded_slice_rebinding_entry.py').write_text(
        'import shared.task_metadata as tm\n'
        "tm.SLICES = tm.slice_table(*(s for k, s in tm.SLICES.items() if k != 'deploy_state'))\n",
        encoding='utf-8',
    )

    probe = probe_slice_table('seeded_slice_rebinding_entry', extra_sys_path=(tmp_path,))

    expected = [row for row in fingerprint(registered_slices()) if row[0] != 'deploy_state']
    assert probe.slices == expected, (
        'the probe must read the table after its entry module rebound it, without deploy_state:\n'
        f'  probe:    {probe.slices}\n'
        f'  expected: {expected}'
    )
