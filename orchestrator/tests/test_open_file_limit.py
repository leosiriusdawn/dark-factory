"""Raising the orchestrator's open-file soft limit (RLIMIT_NOFILE) at startup.

The real effect is exercised in CHILD interpreters only: lowering the pytest
worker's own limit would starve every later test on that worker, and an
unprivileged process cannot raise a hard limit it has lowered.
"""

from __future__ import annotations

import json
import resource
import sys

import pytest
from shared.testing_own_time import run_on_own_time

from orchestrator.open_file_limit import OpenFileLimit, soft_limit_to_raise_to

pytestmark = pytest.mark.medium

_UNLIMITED = resource.RLIM_INFINITY
_CHILD_OWN_TIME_BUDGET_SECS = 60.0


@pytest.mark.parametrize(
    ('soft', 'hard', 'target', 'expected'),
    [
        pytest.param(1024, 1048576, 65536, 65536, id='raised-to-target'),
        pytest.param(1024, 4096, 65536, 4096, id='clamped-to-hard'),
        pytest.param(100000, 1048576, 65536, None, id='never-lowered'),
        pytest.param(65536, 1048576, 65536, None, id='already-at-target'),
        pytest.param(1024, _UNLIMITED, 65536, 65536, id='unlimited-hard-does-not-clamp'),
        pytest.param(_UNLIMITED, _UNLIMITED, 65536, None, id='unlimited-soft-left-alone'),
    ],
)
def test_soft_limit_to_raise_to(soft: int, hard: int, target: int, expected: int | None) -> None:
    assert soft_limit_to_raise_to(soft, hard, target) == expected


_CHILD = """
import dataclasses, json, resource, sys

soft, hard, target = (int(arg) for arg in sys.argv[1:])
resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))

from orchestrator.open_file_limit import raise_open_file_soft_limit

returned = raise_open_file_soft_limit(target=target)
print(json.dumps({
    'returned': dataclasses.asdict(returned),
    'in_effect': list(resource.getrlimit(resource.RLIMIT_NOFILE)),
}))
"""


def _raise_in_child(soft: int, hard: int, target: int) -> tuple[OpenFileLimit, OpenFileLimit]:
    child = run_on_own_time(
        [sys.executable, '-c', _CHILD, str(soft), str(hard), str(target)],
        budget=_CHILD_OWN_TIME_BUDGET_SECS,
    )
    assert child.returncode == 0, child.stderr
    report = json.loads(child.stdout)
    in_effect_soft, in_effect_hard = report['in_effect']
    return OpenFileLimit(**report['returned']), OpenFileLimit(in_effect_soft, in_effect_hard)


@pytest.mark.parametrize(
    ('soft', 'hard', 'target', 'expected'),
    [
        pytest.param(256, 1024, 512, OpenFileLimit(512, 1024), id='raised-to-target'),
        pytest.param(256, 1024, 4096, OpenFileLimit(1024, 1024), id='clamped-to-hard'),
        pytest.param(900, 1024, 512, OpenFileLimit(900, 1024), id='never-lowered'),
    ],
)
def test_raise_open_file_soft_limit_applies_the_decision(
    soft: int, hard: int, target: int, expected: OpenFileLimit,
) -> None:
    returned, in_effect = _raise_in_child(soft, hard, target)
    assert in_effect == expected
    assert returned == in_effect
