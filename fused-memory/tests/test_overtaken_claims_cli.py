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
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_helpers import load_script_module
from _overtaken_claims_harness import (
    OTHER_PROJECT,
    PROJECT,
    ScriptedAsker,
    overtaken_claims_harness,
)

from fused_memory.config.schema import (
    FusedMemoryConfig,
    OvertakenClaimsConfig,
    OvertakenClaimsWrites,
)
from fused_memory.maintenance.link_heal_store import CensusFailed, ToolCaller
from fused_memory.maintenance.overtaken_claim_adjudicator import configured_claim_adjudicator
from fused_memory.maintenance.overtaken_claim_file_history import GitFileHistory
from fused_memory.maintenance.overtaken_claim_ledger import SweepLock
from fused_memory.maintenance.overtaken_claim_sweep import REPORT_FILENAME
from fused_memory.models.scope import resolve_project_id

pytestmark = pytest.mark.medium

SCRIPT_PATH = Path(__file__).parent.parent / 'scripts' / 'overtaken_claims.py'

cli = load_script_module(SCRIPT_PATH, mod_name='overtaken_claims_cli')

NOW = datetime(2026, 12, 1, 3, tzinfo=UTC)
T0 = datetime(2026, 11, 1, 12, tzinfo=UTC)


def _config(**overtaken: Any) -> FusedMemoryConfig:
    block = OvertakenClaimsConfig(**{'projects': [PROJECT], **overtaken})
    return FusedMemoryConfig().model_copy(update={'overtaken_claims': block})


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
            adjudicator_for=lambda loaded, _ledger: configured_claim_adjudicator(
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

        code, document, _err = await _run(['sweep'], rig.env(_config()), capsys)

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

        code, document, _err = await _run(['sweep'], rig.env(_config()), capsys)

        assert code == cli.EXIT_FAILED == 1
        assert isinstance(document, dict)
        assert document['complete'] is False

    @pytest.mark.asyncio
    async def test_an_unwritable_report_exits_1(self, rig, capsys):
        await rig.blocker_on_done_task()
        blocker = rig.tmp_path / 'a-regular-file'
        blocker.write_text('not a directory')

        code, document, _err = await _run(
            ['sweep'], rig.env(_config(), report_path=blocker / 'reports' / REPORT_FILENAME), capsys,
        )

        assert code == cli.EXIT_FAILED
        assert isinstance(document, dict)
        assert document['report_unwritten']

    @pytest.mark.asyncio
    async def test_a_dry_run_writes_nothing_though_writes_are_on_and_calibrated(self, rig, capsys):
        await rig.blocker_on_done_task()
        config = _config(writes=OvertakenClaimsWrites(task_link=True))
        rig.write_matching_calibration(config)

        code, document, _err = await _run(['sweep', '--dry-run'], rig.env(config), capsys)

        assert code == cli.EXIT_OK
        assert isinstance(document, dict)
        assert document['dry_run'] is True
        assert rig.harness.mem0.added == []


class TestProjects:
    @pytest.mark.asyncio
    async def test_a_named_project_restricts_the_run(self, rig, capsys):
        code, document, _err = await _run(
            ['sweep', '--project', OTHER_PROJECT], rig.env(_config()), capsys,
        )

        assert code == cli.EXIT_OK
        assert isinstance(document, dict)
        assert document['projects'] == [OTHER_PROJECT]

    @pytest.mark.asyncio
    async def test_the_default_is_the_configured_projects(self, rig, capsys):
        config = _config(projects=[PROJECT, OTHER_PROJECT])

        _code, document, _err = await _run(['sweep'], rig.env(config), capsys)

        assert isinstance(document, dict)
        assert document['projects'] == [PROJECT, OTHER_PROJECT]

    @pytest.mark.asyncio
    async def test_with_none_configured_it_is_the_home_project(self, rig, capsys):
        _code, document, _err = await _run(['sweep'], rig.env(_config(projects=[])), capsys)

        assert isinstance(document, dict)
        assert document['projects'] == [resolve_project_id(str(rig.home_root))]


class TestRefusals:
    @pytest.mark.asyncio
    async def test_a_held_sweep_lock(self, rig, capsys):
        rig.ledger_dir.mkdir()

        with SweepLock(rig.ledger_dir):
            code, _out, err = await _run(['sweep'], rig.env(_config()), capsys)

        assert code == cli.EXIT_REFUSED == 2
        assert 'lock' in err

    @pytest.mark.asyncio
    async def test_an_unreachable_server(self, rig, capsys):
        code, _out, err = await _run(['sweep'], rig.env(_config(), caller=_unreachable), capsys)

        assert code == cli.EXIT_REFUSED
        assert 'ConnectionRefusedError' in err

    @pytest.mark.asyncio
    async def test_a_failed_census(self, rig, capsys):
        code, _out, err = await _run(['sweep'], rig.env(_config(), census=FailingCensus()), capsys)

        assert code == cli.EXIT_REFUSED
        assert 'qdrant is down' in err

    @pytest.mark.asyncio
    async def test_an_invalid_calibration_file(self, rig, capsys):
        rig.calibration_path.write_text('{"records": [{"kind": "task_link"}]}')

        code, _out, err = await _run(['sweep'], rig.env(_config()), capsys)

        assert code == cli.EXIT_REFUSED
        assert str(rig.calibration_path) in err


class TestRoots:
    @pytest.mark.asyncio
    async def test_it_prints_each_covered_root_and_names_the_rootless(self, rig, capsys):
        config = _config(projects=[PROJECT, OTHER_PROJECT, 'ghost'])

        code, out, err = await _run(['roots'], rig.env(config), capsys)

        assert code == cli.EXIT_OK
        assert isinstance(out, str)
        assert out.splitlines() == [rig.harness.roots[PROJECT], rig.harness.roots[OTHER_PROJECT]]
        assert all(Path(line).is_absolute() for line in out.splitlines())
        assert 'ghost' in err
