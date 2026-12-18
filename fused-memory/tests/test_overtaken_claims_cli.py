"""The overtaken-claims operator script (task 12466; PRD fused-recall-relations-and-routes C7).

``scripts/overtaken_claims.py`` is driven through ``await run(argv, env)``. The
env swaps in the in-process server of ``_overtaken_claims_harness`` as the
transport and its census, a scripted judge, and tmp directories for the
ledger, the report, the home project and the calibration file.

Exit codes: 0 for a complete run, 1 when a judgment, read or write failed or
the report could not be written, 2 when the run was refused before it began.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _fm_helpers import load_script_module
from _invocation_ledger import invocation_rows
from _invocation_tokens import agent_result_with_tokens
from _overtaken_claims_harness import (
    OTHER_PROJECT,
    PROJECT,
    ScriptedAsker,
    overtaken_claims_harness,
)
from shared.cli_invoke import invoke_with_cap_retry
from shared.config_models import UsageCapConfig
from shared.testing_reserve import fake_tokens, write_reserve_accounts_file

from fused_memory.config.schema import (
    FusedMemoryConfig,
    OvertakenClaimsConfig,
    OvertakenClaimsWrites,
)
from fused_memory.maintenance.link_heal_store import CensusFailed, ToolCaller
from fused_memory.maintenance.overtaken_claim_adjudicator import configured_claim_adjudicator
from fused_memory.maintenance.overtaken_claim_file_history import GitFileHistory
from fused_memory.maintenance.overtaken_claim_ledger import LEDGER_FILENAME, SweepLock
from fused_memory.maintenance.overtaken_claim_sweep import REPORT_FILENAME
from fused_memory.models.invocation_ledger import invocations_ledger_path
from fused_memory.models.scope import resolve_project_id

pytestmark = pytest.mark.medium

SCRIPT_PATH = Path(__file__).parent.parent / 'scripts' / 'overtaken_claims.py'

cli = load_script_module(SCRIPT_PATH, mod_name='overtaken_claims_cli')

NOW = datetime(2026, 12, 1, 3, tzinfo=UTC)
T0 = datetime(2026, 11, 1, 12, tzinfo=UTC)


POOL_ACCOUNTS = ('max-t',)


@pytest.fixture(autouse=True)
def pool_tokens(monkeypatch):
    """The test roster's fake tokens, so every sweep opens the production pool over it."""
    for name, token in fake_tokens(POOL_ACCOUNTS).items():
        monkeypatch.setenv(name, token)


def _config(roster: Path, **overtaken: Any) -> FusedMemoryConfig:
    block = OvertakenClaimsConfig(**{'projects': [PROJECT], **overtaken})
    return FusedMemoryConfig().model_copy(update={
        'overtaken_claims': block, 'usage_cap': UsageCapConfig(accounts_file=str(roster)),
    })


class FailingCensus:
    async def declaring_notes(self, project_id: str) -> list[Any]:
        raise CensusFailed(project_id, 'ResponseHandlingException', 'qdrant is down')


async def _unreachable(tool: str, arguments: dict[str, Any]) -> dict[str, Any] | None:
    raise ConnectionRefusedError('nothing listens on the server port')


class Rig:
    """One harness, a scripted judge and the tmp paths a CLI run uses."""

    def __init__(self, harness: Any, tmp_path: Path) -> None:
        self.harness = harness
        self.tmp_path = tmp_path
        self.ledger_dir = tmp_path / 'reconciliation'
        self.home_root = tmp_path / 'home'
        self.home_root.mkdir()
        self.calibration_path = tmp_path / 'overtaken_claims_calibration.json'
        self.asker = ScriptedAsker()
        pool_dir = tmp_path / 'pool'
        pool_dir.mkdir()
        self.roster = write_reserve_accounts_file(pool_dir, POOL_ACCOUNTS, block=None)

    def env(
        self,
        config: FusedMemoryConfig,
        *,
        caller: ToolCaller | None = None,
        census: Any = None,
        report_path: Path | None = None,
    ) -> Any:
        return cli.OvertakenClaimsEnv(
            config_loader=lambda _path: config,
            tool_caller_for=lambda _url: contextlib.nullcontext(caller or self.harness.tool_caller()),
            census_for=lambda _config: contextlib.nullcontext(census or self.harness.census()),
            adjudicator_for=lambda loaded, _ledger, _gate: configured_claim_adjudicator(
                loaded.overtaken_claims, ask=self.asker,
            ),
            history=GitFileHistory(),
            ledger_dir_for=lambda _config: self.ledger_dir,
            report_path_for=lambda _config: report_path or self.ledger_dir / REPORT_FILENAME,
            home_root_for=lambda _config: self.home_root,
            project_roots_for=lambda _home: dict(self.harness.roots),
            calibration_path=self.calibration_path,
            now=lambda: NOW,
        )

    def write_matching_calibration(self, config: FusedMemoryConfig) -> None:
        identity = configured_claim_adjudicator(config.overtaken_claims, ask=self.asker).identity
        self.calibration_path.write_text(json.dumps({'records': [{
            'kind': 'task_link', 'model': identity.model, 'prompt_sha256': identity.prompt_sha256,
            'rated': 60, 'agreement': 0.92, 'overtaken_share': 0.4,
            'overtaken_share_band': [0.2, 0.6], 'ruled_by': 'leo', 'ruled_at': '2026-12-20',
        }]}))

    async def blocker_on_done_task(self) -> str:
        task = await self.harness.add_task('unpark the lane')
        self.harness.finish_task(task)
        return self.harness.seed_note(
            'The merge lane stays parked until its blocker lands.',
            [{'id': int(task), 'relation': 'blocker'}], created_at=T0,
        )


@pytest_asyncio.fixture
async def harness(tmp_path, mock_config, build_memory_service):
    async with overtaken_claims_harness(tmp_path, mock_config, build_memory_service) as built:
        yield built


@pytest.fixture
def rig(harness, tmp_path) -> Rig:
    return Rig(harness, tmp_path)


async def _run(argv: list[str], env: Any, capsys: Any) -> tuple[int, dict[str, Any] | str, str]:
    code = await cli.run(argv, env)
    out, err = capsys.readouterr()
    try:
        return code, json.loads(out), err
    except json.JSONDecodeError:
        return code, out, err


class TestSweep:
    @pytest.mark.asyncio
    async def test_a_complete_shadow_run_prints_its_document_and_exits_0(self, rig, capsys):
        await rig.blocker_on_done_task()

        code, document, _err = await _run(['sweep'], rig.env(_config(rig.roster)), capsys)

        assert code == cli.EXIT_OK == 0
        assert isinstance(document, dict)
        assert document['standing'] == {'task_link': 'writes_off', 'file_marker': 'writes_off'}
        assert document['counts']['judged'] == 1
        assert document['report_path'] == str(rig.ledger_dir / REPORT_FILENAME)
        report = json.loads((rig.ledger_dir / REPORT_FILENAME).read_text())
        assert report['run_id'] == document['run_id']

    @pytest.mark.asyncio
    async def test_a_failed_judgment_exits_1(self, rig, capsys):
        await rig.blocker_on_done_task()
        rig.asker = ScriptedAsker(fail=True)

        code, document, _err = await _run(['sweep'], rig.env(_config(rig.roster)), capsys)

        assert code == cli.EXIT_FAILED == 1
        assert isinstance(document, dict)
        assert document['complete'] is False

    @pytest.mark.asyncio
    async def test_an_unwritable_report_exits_1(self, rig, capsys):
        await rig.blocker_on_done_task()
        blocker = rig.tmp_path / 'a-regular-file'
        blocker.write_text('not a directory')

        code, document, _err = await _run(
            ['sweep'], rig.env(_config(rig.roster), report_path=blocker / 'reports' / REPORT_FILENAME), capsys,
        )

        assert code == cli.EXIT_FAILED
        assert isinstance(document, dict)
        assert document['report_unwritten']

    @pytest.mark.asyncio
    async def test_a_dry_run_writes_nothing_though_writes_are_on_and_calibrated(self, rig, capsys):
        await rig.blocker_on_done_task()
        config = _config(rig.roster, writes=OvertakenClaimsWrites(task_link=True))
        rig.write_matching_calibration(config)

        code, document, _err = await _run(['sweep', '--dry-run'], rig.env(config), capsys)

        assert code == cli.EXIT_OK
        assert isinstance(document, dict)
        assert document['dry_run'] is True
        assert rig.harness.mem0.added == []


class TestThePool:
    """The judge's calls run on the fleet account pool, never the host login (task 10768)."""

    @pytest.mark.asyncio
    async def test_the_judges_calls_land_under_a_pool_account(self, rig, capsys):
        await rig.blocker_on_done_task()
        served = agent_result_with_tokens(success=True, structured_output={'verdicts': [
            {'id': 'c1', 'verdict': 'holds', 'sentence': 'It holds.'},
        ]})
        env = dataclasses.replace(
            rig.env(_config(rig.roster, shard_size=1)),
            adjudicator_for=lambda loaded, ledger, gate: configured_claim_adjudicator(
                loaded.overtaken_claims,
                brief_text='Judge each claim.',
                ledger=ledger,
                usage_gate=gate,
                invoke=functools.partial(
                    invoke_with_cap_retry, invoke_fn=AsyncMock(return_value=served),
                ),
            ),
        )

        code, document, _err = await _run(['sweep'], env, capsys)

        assert code == cli.EXIT_OK
        assert isinstance(document, dict)
        assert document['counts']['judged'] == 1
        assert document['counts']['failed_judgments'] == 0
        rows = await invocation_rows(invocations_ledger_path(rig.ledger_dir))
        assert rows
        assert {row['account_name'] for row in rows} == {'max-t'}

    @pytest.mark.asyncio
    async def test_no_pool_account_is_refused_before_any_run(self, rig, capsys, monkeypatch):
        await rig.blocker_on_done_task()
        for name in fake_tokens(POOL_ACCOUNTS):
            monkeypatch.delenv(name)

        code, _out, err = await _run(['sweep'], rig.env(_config(rig.roster)), capsys)

        assert code == cli.EXIT_REFUSED
        assert 'refused' in err
        assert 'max-t' in err
        assert rig.asker.shards == []
        with contextlib.closing(sqlite3.connect(rig.ledger_dir / LEDGER_FILENAME)) as db:
            assert db.execute('SELECT COUNT(*) FROM runs').fetchone() == (0,)


class TestProjects:
    @pytest.mark.asyncio
    async def test_a_named_project_restricts_the_run(self, rig, capsys):
        code, document, _err = await _run(
            ['sweep', '--project', OTHER_PROJECT], rig.env(_config(rig.roster)), capsys,
        )

        assert code == cli.EXIT_OK
        assert isinstance(document, dict)
        assert document['projects'] == [OTHER_PROJECT]

    @pytest.mark.asyncio
    async def test_the_default_is_the_configured_projects(self, rig, capsys):
        config = _config(rig.roster, projects=[PROJECT, OTHER_PROJECT])

        _code, document, _err = await _run(['sweep'], rig.env(config), capsys)

        assert isinstance(document, dict)
        assert document['projects'] == [PROJECT, OTHER_PROJECT]

    @pytest.mark.asyncio
    async def test_with_none_configured_it_is_the_home_project(self, rig, capsys):
        _code, document, _err = await _run(['sweep'], rig.env(_config(rig.roster, projects=[])), capsys)

        assert isinstance(document, dict)
        assert document['projects'] == [resolve_project_id(str(rig.home_root))]


class TestRefusals:
    @pytest.mark.asyncio
    async def test_a_held_sweep_lock(self, rig, capsys):
        rig.ledger_dir.mkdir()

        with SweepLock(rig.ledger_dir):
            code, _out, err = await _run(['sweep'], rig.env(_config(rig.roster)), capsys)

        assert code == cli.EXIT_REFUSED == 2
        assert 'lock' in err

    @pytest.mark.asyncio
    async def test_an_unreachable_server(self, rig, capsys):
        code, _out, err = await _run(['sweep'], rig.env(_config(rig.roster), caller=_unreachable), capsys)

        assert code == cli.EXIT_REFUSED
        assert 'ConnectionRefusedError' in err

    @pytest.mark.asyncio
    async def test_a_failed_census(self, rig, capsys):
        code, _out, err = await _run(['sweep'], rig.env(_config(rig.roster), census=FailingCensus()), capsys)

        assert code == cli.EXIT_REFUSED
        assert 'qdrant is down' in err

    @pytest.mark.asyncio
    async def test_an_invalid_calibration_file(self, rig, capsys):
        rig.calibration_path.write_text('{"records": [{"kind": "task_link"}]}')

        code, _out, err = await _run(['sweep'], rig.env(_config(rig.roster)), capsys)

        assert code == cli.EXIT_REFUSED
        assert str(rig.calibration_path) in err


class TestRoots:
    @pytest.mark.asyncio
    async def test_it_prints_each_covered_root_and_names_the_rootless(self, rig, capsys):
        config = _config(rig.roster, projects=[PROJECT, OTHER_PROJECT, 'ghost'])

        code, out, err = await _run(['roots'], rig.env(config), capsys)

        assert code == cli.EXIT_OK
        assert isinstance(out, str)
        assert out.splitlines() == [rig.harness.roots[PROJECT], rig.harness.roots[OTHER_PROJECT]]
        assert all(Path(line).is_absolute() for line in out.splitlines())
        assert 'ghost' in err
