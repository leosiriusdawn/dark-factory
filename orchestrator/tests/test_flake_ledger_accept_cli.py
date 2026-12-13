"""`orchestrator flake-ledger-accept` end to end (task 13113, PRD §5.9's accepted exception).

The verb reads the owner over the real McpSession wire from a :class:`StubMcpServer`
standing in for fused-memory, so each test carries ``real_mcp_session``, and it writes
the acceptance into the seeded project's own ledger.  All sync: the command runs its own
event loop.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml
from _flake_ledger_seed import seed_debt
from click.testing import CliRunner, Result
from shared.testing_mcp_stub import StubMcpServer

from orchestrator.cli import main
from orchestrator.flake_debt_acceptance import DebtAcceptance, acceptances_covering
from orchestrator.flake_ledger import ensure_schema, ledger_db_path, read_debt

pytestmark = pytest.mark.medium

TEST_ID = 'tests/test_a.py::test_one'
OWNER = '4242'
RULING = 'Leo 2026-11-28, item 731'


def _project(tmp_path: Path) -> tuple[Path, Path]:
    """A config at the project root and a ledger with *TEST_ID*'s row open on *OWNER*.

    The project root is ``tmp_path`` itself, because conftest's ``_isolate_orch_config``
    pins ``ORCH_PROJECT_ROOT`` there and the environment outranks the YAML.
    """
    cfg = tmp_path / 'dark-factory-orchestrator.yaml'
    cfg.write_text(yaml.dump({'project_root': str(tmp_path)}))
    db_path = ledger_db_path(tmp_path)
    db_path.parent.mkdir(parents=True)
    ensure_schema(db_path)
    seed_debt(db_path, test_id=TEST_ID, opened_at='2026-11-28T09:00:00+00:00', owner_task_id=OWNER)
    return cfg, db_path


def _accept_over_the_wire(
    cfg: Path, monkeypatch: pytest.MonkeyPatch, owner_status: str,
) -> tuple[Result, tuple[Mapping[str, Any], ...]]:
    """Run the verb against a fused-memory whose ``get_task`` reads *OWNER* as
    *owner_status*; the result and the ``get_task`` calls it answered."""

    def tools(name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
        return {'id': OWNER, 'status': owner_status}

    with StubMcpServer(stateful=False, tools=tools) as fused_memory:
        monkeypatch.setenv('ORCH_FUSED_MEMORY__URL', fused_memory.url)
        result = CliRunner().invoke(
            main, ['flake-ledger-accept', TEST_ID, '--ruling', RULING, '--config', str(cfg)],
        )
    return result, fused_memory.tool_call_arguments('get_task')


def _covering(db_path: Path) -> dict[str, DebtAcceptance] | None:
    row = read_debt(db_path, TEST_ID)
    assert row is not None
    return acceptances_covering(db_path, [row])


@pytest.mark.real_mcp_session
def test_a_cancelled_owner_is_accepted_and_recorded(tmp_path: Path, monkeypatch):
    cfg, db_path = _project(tmp_path)

    result, owner_reads = _accept_over_the_wire(cfg, monkeypatch, 'cancelled')

    assert result.exit_code == 0, result.output
    assert result.stdout == (
        f"accepted {TEST_ID} cycle 1 owner {OWNER} as won't-fix: {RULING}\n"
    )
    assert owner_reads == ({'id': OWNER, 'project_root': str(tmp_path)},)
    covering = _covering(db_path)
    assert covering is not None
    assert [
        (a.test_id, a.open_count, a.owner_task_id, a.ruling) for a in covering.values()
    ] == [(TEST_ID, 1, OWNER, RULING)]


@pytest.mark.real_mcp_session
def test_a_live_owner_is_refused_on_stderr_and_nothing_is_written(tmp_path: Path, monkeypatch):
    cfg, db_path = _project(tmp_path)

    result, owner_reads = _accept_over_the_wire(cfg, monkeypatch, 'pending')

    assert result.exit_code == 1, result.output
    assert result.stdout == ''
    assert result.stderr.startswith('flake-ledger-accept: owner_not_closed: '), result.stderr
    assert 'pending' in result.stderr, result.stderr
    assert len(owner_reads) == 1
    assert _covering(db_path) == {}
