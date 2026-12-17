"""Each cap-retry attempt gets its own child cgroup, and its reading lands on its own invocations row.

PRD ``plans/per-consumer-resource-recording-prd.md`` C5 and the §7 rows
"Retry spawns" and "Agent joins before exec, sandbox on". The gate-cost tests
drive ``invoke_with_cap_retry`` through the real runner with a
``_cgroup_placement_doubles.FakeCgroupPlacement`` over plain tmp directories.
The ``host`` test uses a real delegated cgroup and a real Landlock wrap.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _cgroup_placement_doubles import (
    DelegatedChildPlacement,
    FakeCgroupPlacement,
    delegated_service_cgroup,
    joined_pids,
    seeded_cpu_usec,
    seeded_memory_peak,
)

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cgroup_placement import (
    RESOURCE_COLUMNS,
    AttemptResources,
    CgroupCapture,
    resource_column_values,
)
from shared.cli_invoke import invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.cost_store import CostStore
from shared.sandbox.landlock import build_landlock_command, is_landlock_available
from shared.testing import make_gate_mock
from shared.testing_fake_claude import install_fake_claude_cli
from shared.testing_retry_clock import fake_retry_clock
from shared.usage_gate import AccountVerdict

pytestmark = pytest.mark.medium

_RESOURCE_NAMES = tuple(name for name, _ in RESOURCE_COLUMNS)
_MIB = 1024 * 1024


def _envelope(**fields: Any) -> str:
    return json.dumps({
        'type': 'result',
        'subtype': 'success',
        'is_error': False,
        'result': 'done',
        'session_id': 'S2',
        'num_turns': 1,
        'duration_ms': 10,
        'total_cost_usd': 0.01,
        **fields,
    })


_CAP_ENVELOPE = _envelope(is_error=True, result=REAL_CLI_CAP_HIT_MESSAGES[0], session_id='S1')
_SUCCESS_ENVELOPE = _envelope()


def _rows(db: Path, columns: tuple[str, ...]) -> list[tuple[Any, ...]]:
    conn = sqlite3.connect(db)
    try:
        return conn.execute(
            f'SELECT {", ".join(columns)} FROM invocations ORDER BY attempt'
        ).fetchall()
    finally:
        conn.close()


@pytest.fixture
def fake_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A fake ``claude`` that caps, then succeeds; reached through ``CLAUDE_BINARY``."""
    fake = install_fake_claude_cli(tmp_path / 'fake', [_CAP_ENVELOPE, _SUCCESS_ENVELOPE])
    monkeypatch.setenv('CLAUDE_BINARY', str(fake.executable))
    monkeypatch.delenv('DF_AGENT_CPU_GOVERN', raising=False)


async def _cap_then_success(tmp_path: Path, **kwargs: Any) -> Path:
    """Run one capped-then-served call through the real runner; return the runs.db path."""
    db = tmp_path / 'runs.db'
    gate = make_gate_mock(
        account_count=2,
        before_invoke=AsyncMock(side_effect=['tok-a', 'tok-b']),
        verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
    )
    _, clock = fake_retry_clock()
    async with CostStore(db) as store:
        result = await invoke_with_cap_retry(
            gate, 'retry-spawns',
            clock=clock, resume_on_cap_hit=False,
            cost_store=store, run_id='run-1', project_id='proj', role='implementer',
            prompt='p', system_prompt='s', cwd=tmp_path, model='opus',
            **kwargs,
        )
    assert result.success is True, result.output
    return db


class TestRetrySpawns:
    @pytest.mark.timeout(60)
    async def test_each_attempt_joins_its_own_child_and_writes_its_own_reading(
        self, tmp_path: Path, fake_cli: None,
    ):
        placement = FakeCgroupPlacement(tmp_path / 'svc')

        db = await _cap_then_success(tmp_path, placement=placement)

        children = [placed.cgroup_dir for placed in placement.placed]
        assert children == [tmp_path / 'svc' / 'agent-1', tmp_path / 'svc' / 'agent-2']
        pids = [joined_pids(child) for child in children]
        assert [len(joined) for joined in pids] == [1, 1]
        assert pids[0] != pids[1]
        rows = _rows(db, ('invocation_id', 'attempt', 'cgroup_capture', 'cpu_usec', 'memory_peak_bytes'))
        assert len({row[0] for row in rows}) == 1
        assert [row[1:] for row in rows] == [
            (1, 'exit', seeded_cpu_usec(1), seeded_memory_peak(1)),
            (2, 'exit', seeded_cpu_usec(2), seeded_memory_peak(2)),
        ]

    @pytest.mark.timeout(60)
    async def test_without_a_placement_the_resource_columns_stay_null(
        self, tmp_path: Path, fake_cli: None,
    ):
        db = await _cap_then_success(tmp_path)

        assert _rows(db, _RESOURCE_NAMES) == [(None,) * 9, (None,) * 9]


_READING = AttemptResources(
    cgroup_capture=CgroupCapture.EXIT,
    cgroup_capture_reason='read agent-1 at exit',
    cpu_usec=1234,
    memory_peak_bytes=5678,
)


async def _with_invoke_fn(tmp_path: Path, **kwargs: Any) -> tuple[AsyncMock, Path]:
    db = tmp_path / 'runs.db'
    invoke_fn = AsyncMock(
        return_value=AgentResult(success=True, output='ok', cgroup_resources=_READING),
    )
    gate = make_gate_mock(verdicts=[AccountVerdict.SERVED])
    _, clock = fake_retry_clock()
    async with CostStore(db) as store:
        await invoke_with_cap_retry(
            gate, 'custom-invoke', invoke_fn=invoke_fn, clock=clock,
            cost_store=store, run_id='run-1', prompt='p', **kwargs,
        )
    return invoke_fn, db


class TestACustomInvokeFn:
    async def test_the_placement_reaches_every_dispatch(self, tmp_path: Path):
        placement = FakeCgroupPlacement(tmp_path / 'svc')

        invoke_fn, _ = await _with_invoke_fn(tmp_path, placement=placement)

        assert invoke_fn.await_count == 1
        assert all(call.kwargs['placement'] is placement for call in invoke_fn.await_args_list)

    async def test_without_a_placement_no_placement_kwarg_is_passed(self, tmp_path: Path):
        invoke_fn, _ = await _with_invoke_fn(tmp_path)

        assert invoke_fn.await_args is not None
        assert 'placement' not in invoke_fn.await_args.kwargs

    async def test_the_row_records_the_results_reading(self, tmp_path: Path):
        _, db = await _with_invoke_fn(tmp_path)

        assert _rows(db, _RESOURCE_NAMES) == [resource_column_values(_READING)]


# ── host: a real delegated cgroup, joined through a real Landlock wrap ───────

_HOST_STUB = """\
#!{python}
import sys
open({cgroup_out!r}, 'w').write(open('/proc/self/cgroup').read())
sys.stdin.read()
block = b'x' * (64 << 20)
print({envelope})
"""


@pytest.fixture
def delegated_service() -> Iterator[Path]:
    with delegated_service_cgroup() as service_dir:
        yield service_dir


@pytest.mark.host
@pytest.mark.timeout(60)
async def test_a_real_delegated_child_is_joined_before_the_sandbox_and_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, delegated_service: Path,
):
    if not is_landlock_available():
        pytest.skip('Landlock is not available on this kernel')
    worktree = tmp_path / 'wt'
    worktree.mkdir()
    cgroup_out = worktree / 'out' / 'cgroup.txt'
    stub = tmp_path / 'claude'
    stub.write_text(_HOST_STUB.format(
        python=sys.executable, cgroup_out=str(cgroup_out), envelope=repr(_SUCCESS_ENVELOPE),
    ))
    stub.chmod(0o755)
    monkeypatch.setenv('CLAUDE_BINARY', str(stub))
    monkeypatch.delenv('DF_AGENT_CPU_GOVERN', raising=False)
    placement = DelegatedChildPlacement(delegated_service)
    db = tmp_path / 'runs.db'

    async with CostStore(db) as store:
        result = await invoke_with_cap_retry(
            None, 'host-join',
            cost_store=store, run_id='run-1', project_id='proj', role='implementer',
            prompt='p', system_prompt='s', cwd=worktree, model='opus',
            sandbox_wrap=lambda cmd: build_landlock_command(cmd, worktree, ['out']),
            placement=placement,
        )

    assert result.success is True, result.stderr
    assert cgroup_out.read_text().strip().endswith('/agent-1')
    [(capture, cpu_usec, memory_peak)] = _rows(
        db, ('cgroup_capture', 'cpu_usec', 'memory_peak_bytes'),
    )
    assert capture == 'exit'
    assert cpu_usec > 0
    assert memory_peak >= 64 * _MIB
    assert not (delegated_service / 'agent-1').exists()
