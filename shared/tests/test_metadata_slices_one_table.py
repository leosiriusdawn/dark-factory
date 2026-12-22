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

import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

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
_SHAPES = ('setitem', 'delitem', *_MUTATOR_METHODS, 'augassign', 'rebind', 'unbind')

#: The packages the PRD names; the glob must reach every one, or the scan proves nothing.
_REQUIRED_SRC_TREES = frozenset({'dashboard/src', 'fused-memory/src', 'orchestrator/src', 'shared/src'})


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


def scan_source(source: str, *, path: Path, module: str) -> ScanResult:
    """Every write in *source*, the file at *path* imported as *module*, to a binding of the target."""
    raise NotImplementedError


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
