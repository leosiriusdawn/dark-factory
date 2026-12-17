"""The ratchet against new private reach into the UsageGate from test code (S20 κ1).

A test that reaches ``gate._<name>`` pins the gate's implementation instead of
its behaviour. The gate has a public test seam (``account_snapshot``,
``shared.testing.drive_to`` / ``claim_probe`` / ``snapshot_of``, ``InvokeSlot.observe``, cost
rows), and the reaches still in the tree are counted per test file in
``usage_gate_private_reach_baseline.json``. A count may fall and never rise.

The scanner lives in ``_usage_gate_private_reach.py``; the comparison is the
house multiset ratchet, ``shared.ratchet``.
"""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest
from _layering_scan import tracked_python_files
from _usage_gate_private_reach import (
    BASELINE_PATH,
    count_private_reach,
    is_test_path,
    measure,
)

from shared.ratchet import excess, load
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]

_REPO_ROOT = Path(__file__).resolve().parents[2]
_THIS_FILE = Path(__file__).resolve().relative_to(_REPO_ROOT).as_posix()


def _count(source: str) -> int:
    return count_private_reach(textwrap.dedent(source))


@pytest.mark.parametrize(
    'source',
    [
        pytest.param('gate._accounts[0]\n', id='subscript'),
        pytest.param('gate._run_probe = x\n', id='assignment-target'),
        pytest.param('del gate._x\n', id='del'),
        pytest.param('async def f(gate):\n    await gate._on_sighup_async()\n', id='await-call'),
        pytest.param("patch.object(gate, '_fire_cost_event')\n", id='patch-object'),
        pytest.param("getattr(gate, '_x', None)\n", id='getattr'),
        pytest.param("monkeypatch.setattr(gate, '_y', v)\n", id='monkeypatch-setattr'),
    ],
)
def test_one_private_reach_counts_one(source: str) -> None:
    assert _count(source) == 1


def test_every_reach_in_a_file_counts() -> None:
    source = """
        gate._accounts[0].token
        gate._open.is_set()
        patch.object(gate, '_fire_cost_event')
    """
    assert _count(source) == 3


@pytest.mark.parametrize(
    'source',
    [
        pytest.param('gate.account_snapshot()\n', id='public-call'),
        pytest.param('gate.__class__\n', id='dunder'),
        pytest.param('usage_gate._read_oauth_token\n', id='module-receiver'),
        pytest.param('self._gate\n', id='self-attribute'),
        pytest.param('other._x\n', id='other-receiver'),
        pytest.param("patch.object(gate, 'detect_cap_hit')\n", id='patch-public-name'),
        pytest.param("getattr(gate, '__dict__')\n", id='getattr-dunder'),
        pytest.param('x = 1  # gate._accounts\n', id='comment'),
        pytest.param('"""gate._accounts"""\n', id='docstring'),
        pytest.param("x = 'gate._accounts[0]'\n", id='string-literal'),
    ],
)
def test_not_a_private_reach_counts_zero(source: str) -> None:
    assert _count(source) == 0


@pytest.mark.parametrize(
    ('path', 'kept'),
    [
        ('shared/tests/x.py', True),
        ('tests/repo_guards/x.py', True),
        ('orchestrator/tests/_orch_helpers.py', True),
        ('shared/src/shared/testing.py', False),
        ('shared/tests/README.md', False),
    ],
)
def test_is_test_path_keeps_python_under_a_tests_directory(path: str, kept: bool) -> None:
    assert is_test_path(path) is kept


def test_no_test_file_reaches_further_into_the_gate_than_its_baseline() -> None:
    current = measure(_REPO_ROOT, tracked_python_files(_REPO_ROOT))

    assert _THIS_FILE in current.scanned, (
        f'the scan never read {_THIS_FILE}; it is not measuring the test tree'
    )
    baseline = load(BASELINE_PATH)
    over = excess(current.enumeration, baseline)
    assert not over, (
        'Test files reach UsageGate private names (gate._<name>) beyond their baseline:\n'
        + '\n'.join(
            f'  {path}: baseline {baseline.counts.get(path, 0)}, now '
            f'{current.enumeration.counts[path]}. Move the test onto the public seam '
            '(account_snapshot, shared.testing.drive_to / claim_probe / snapshot_of, '
            'InvokeSlot.observe, cost rows); never raise the baseline.'
            + (
                ' A path with no baseline row is new: a renamed or split file counts as one, '
                'so migrate its reaches before moving them.'
                if path not in baseline.counts else ''
            )
            for path in sorted(over)
        )
    )
