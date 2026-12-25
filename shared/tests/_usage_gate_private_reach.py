"""Count the test tree's reaches into UsageGate private names, for the S20 κ1 ratchet.

A reach is ``gate._<name>`` (an attribute, dunders excluded, whose receiver is
the bare name ``gate``) or a call whose first two arguments are ``gate`` and a
str literal naming such an attribute: ``patch.object(gate, '_x')``,
``getattr(gate, '_x', None)``, ``monkeypatch.setattr(gate, '_y', v)``. It is
counted on the AST, so prose (comments, docstrings, strings) never counts. The
scope is every git-tracked ``.py`` file with a ``tests`` directory component,
keyed by its repo-relative path.

``shared/tests/test_usage_gate_private_reach_ratchet.py`` compares a fresh
measure with ``usage_gate_private_reach_baseline.json`` through the house
multiset ratchet (``shared.ratchet``): a count may fall, never rise.

The baseline is keyed by path, so a file that still holds reaches cannot be
renamed or split until they are migrated: every reach that lands under a new
path is a rise from that path's baseline of 0, and there is no verb that
carries a count from one key to another. That is deliberate pressure: a
heuristic-14 split of a gate suite (``shared/tests/test_usage_gate.py``, say)
starts by moving the tests it splits onto the public seam.

Lowering the baseline after moving a test onto the public seam (κ2, task 9863,
and later tasks):

    uv run --project shared python shared/tests/_usage_gate_private_reach.py tighten

writes the pointwise minimum of the baseline and a fresh measure and prints
what left. Seeding is a one-time step and refuses when the baseline exists:

    uv run --project shared python shared/tests/_usage_gate_private_reach.py seed
"""

from __future__ import annotations

import ast
import re
import sys
from collections.abc import Iterable, Sequence
from pathlib import Path, PurePosixPath
from typing import NamedTuple

from _layering_scan import tracked_python_files

from shared.ratchet import Enumeration, dump, load, tighten_into

REPO_ROOT = Path(__file__).resolve().parents[2]
BASELINE_PATH = Path(__file__).resolve().parent / 'usage_gate_private_reach_baseline.json'

RECEIVER = 'gate'

PARAMS: dict[str, object] = {
    'receiver': RECEIVER,
    'scope': "git-tracked .py files with a 'tests' directory component, keyed by repo-relative path",
    'rule': (
        'an attribute gate._<name> (dunders excluded), plus a call whose first argument is '
        'gate and whose second is a str literal naming such an attribute; counted on the AST'
    ),
}

# Cheap text prefilter: only a file that could hold a reach is parsed.
_CANDIDATE = re.compile(r"\b" + RECEIVER + r"""(?:\._|\s*,\s*['"]_)""")


class Measurement(NamedTuple):
    """A measure of the test tree: the ratchet's enumeration, and every path read."""

    enumeration: Enumeration
    scanned: tuple[str, ...]


def _is_private(name: str) -> bool:
    return name.startswith('_') and not (name.startswith('__') and name.endswith('__'))


def _is_receiver(node: ast.expr) -> bool:
    return isinstance(node, ast.Name) and node.id == RECEIVER


def _is_private_attribute(node: ast.AST) -> bool:
    """``gate._x``: an attribute of the receiver with a private name."""
    return isinstance(node, ast.Attribute) and _is_receiver(node.value) and _is_private(node.attr)


def _is_private_name_call(node: ast.AST) -> bool:
    """``f(gate, '_x', ...)``: a call naming a private attribute of the receiver by string."""
    if not isinstance(node, ast.Call) or len(node.args) < 2:
        return False
    target, name = node.args[0], node.args[1]
    return (
        _is_receiver(target)
        and isinstance(name, ast.Constant)
        and isinstance(name.value, str)
        and _is_private(name.value)
    )


def _count_tree(tree: ast.AST) -> int:
    return sum(
        1 for node in ast.walk(tree) if _is_private_attribute(node) or _is_private_name_call(node)
    )


def count_private_reach(source: str) -> int:
    """The number of reaches into a ``gate``'s private names in *source*."""
    return _count_tree(ast.parse(source))


def is_test_path(path: str) -> bool:
    """Whether *path* is a ``.py`` file under a ``tests`` directory."""
    parts = PurePosixPath(path).parts
    return path.endswith('.py') and 'tests' in parts[:-1]


def measure(repo_root: Path, tracked_paths: Iterable[str]) -> Measurement:
    """Count every test file's reaches; a file that cannot be read or parsed is named.

    A file with at least one reach gets a count. A file the scan could not read
    or parse goes into ``unreadable`` and makes the enumeration incomplete, so
    the ratchet refuses to compare rather than passing it as zero.
    """
    scanned = tuple(path for path in tracked_paths if is_test_path(path))
    counts: dict[str, int] = {}
    unreadable: list[str] = []
    for path in scanned:
        try:
            source = (repo_root / path).read_text(encoding='utf-8')
        except FileNotFoundError:
            continue  # tracked but deleted in the working tree: nothing to count
        except (OSError, UnicodeDecodeError):
            unreadable.append(path)
            continue
        if not _CANDIDATE.search(source):
            continue
        try:
            found = count_private_reach(source)
        except (SyntaxError, ValueError):
            unreadable.append(path)
            continue
        if found:
            counts[path] = found
    enumeration = Enumeration(
        counts=counts, params=PARAMS, complete=not unreadable, unreadable=tuple(unreadable),
    )
    return Measurement(enumeration, scanned)


def _report(counts: dict[str, int]) -> str:
    lines = [f'  {path}: {count}' for path, count in sorted(counts.items())]
    return '\n'.join([*lines, f'  total: {sum(counts.values())} in {len(counts)} files'])


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args not in (['seed'], ['tighten']):
        print(f'usage: {Path(__file__).name} seed|tighten', file=sys.stderr)
        return 2
    current = measure(REPO_ROOT, tracked_python_files(REPO_ROOT)).enumeration
    if args == ['seed']:
        if BASELINE_PATH.exists():
            print(
                f'refusing to seed: {BASELINE_PATH} exists. Seeding over a baseline widens '
                'the ratchet; lower it with `tighten` instead.',
                file=sys.stderr,
            )
            return 1
        if not current.complete:
            print(f'refusing to seed from an incomplete scan: {list(current.unreadable)}', file=sys.stderr)
            return 1
        dump(current, BASELINE_PATH)
        print(f'seeded {BASELINE_PATH}:\n{_report(dict(current.counts))}')
        return 0
    baseline = load(BASELINE_PATH)
    tightened = tighten_into(current, baseline, BASELINE_PATH)
    left = {
        path: (count, tightened.get(path, 0))
        for path, count in sorted(baseline.counts.items())
        if tightened.get(path, 0) < count
    }
    for path, (before, after) in left.items():
        print(f'  {path}: {before} -> {after}')
    print(f'tightened {BASELINE_PATH}:\n{_report(dict(tightened))}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
