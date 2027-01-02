"""A dispatcher of its own that verifies the test-unit cache's fixture project
(orchestrator/tests/_verify_units_fixture/) through run_scoped_verification, with the real client of this
checkout. Shared by the host tests that verify the fixture end to end."""
from __future__ import annotations

import shutil
import subprocess
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Final, Literal

from _git_fixtures import RepoSeed, build_repo
from _verify_cache_units_fixture_project import FIXTURE, VERIFY_TIMEOUT_SECONDS
from _verify_cache_units_sessions import DEPLOYED
from escalation.queue import EscalationQueue

from orchestrator.config import OrchestratorConfig, VerifyCacheConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.verify import VerifyResult, run_scoped_verification
from orchestrator.verify_cache.modes import CacheMode, TestUnitSwitch
from orchestrator.verify_cache.replay import CacheAccess
from orchestrator.verify_cache.units.dispatch import TestUnitsAccess
from orchestrator.verify_evidence import VerifySite, workflow_verify_event_data

RUN_ID: Final = 'fixture-dispatch'
#: Rust allowed, and A7's cache joined in log, so the verify carries the cache record R7 marks.
_RUST_AUTO = VerifyCacheConfig(task_mode=CacheMode.LOG, units_rust=TestUnitSwitch.AUTO)


class FixtureDispatcher:
    """A dispatcher of its own under *base*, verifying a committed copy of the fixture project at
    *role*, by default as a task worktree is verified, and recording each verdict on a workflow_verify
    row. *added* are files committed beside the fixture's own, by path; its divergences are filed with
    the task server at *task_server_url*, if it has one, and its notices with its own *escalations*.

    *command* is the verify's test command and *verify_cache* its cache configuration. The registry and
    the sessions are under *project_root*, *base*/dispatcher unless told; it may be the checkout."""

    def __init__(
        self, base: Path, added: Mapping[str, str] = MappingProxyType({}), task_server_url: str | None = None,
        role: Literal['merge', 'task'] = 'task', *, command: str = 'python3 verify.py',
        verify_cache: VerifyCacheConfig = _RUST_AUTO, project_root: Path | None = None,
    ) -> None:
        self._command = command
        self._verify_cache = verify_cache
        self._role: Literal['merge', 'task'] = role
        self.escalations = EscalationQueue(base / 'escalations')
        self.checkout = base / 'fixture'
        shutil.copytree(FIXTURE, self.checkout, ignore=shutil.ignore_patterns('target'))
        ignored = (FIXTURE / '.gitignore').read_text() + '.task/\n/data/\n'
        build_repo(self.checkout, RepoSeed(
            files=(('.gitignore', ignored), *added.items()), message='the test-unit cache fixture'))
        self.tip = subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=self.checkout, capture_output=True, text=True, check=True,
        ).stdout.strip()
        (self.checkout / '.task').mkdir()
        self._attempts = 0
        temp = base / 'tmp'
        temp.mkdir()
        self.verify_env = {'TMPDIR': str(temp), 'CARGO_TARGET_DIR': str(base / 'target')}
        self.project_root = project_root or base / 'dispatcher'
        self.project_root.mkdir(exist_ok=True)
        self.access = CacheAccess.on_dispatcher(
            self.project_root, deployed=DEPLOYED, persistent_lane=lambda _worktree: False,
            task_server_url=task_server_url, escalation_queue=lambda: self.escalations)
        self.events = EventStore(base / 'runs.db', run_id=RUN_ID)

    @property
    def units(self) -> TestUnitsAccess:
        assert self.access.units is not None, 'on_dispatcher built no units access'
        return self.access.units

    async def verify(self) -> VerifyResult:
        self._attempts += 1
        config = OrchestratorConfig(
            project_root=self.checkout, verify_cold_preprovision_command='', verify_cache=self._verify_cache,
            test_command=self._command, lint_command='', type_check_command='',
            verify_env=self.verify_env, verify_command_timeout_secs=VERIFY_TIMEOUT_SECONDS,
            verify_cold_command_timeout_secs=VERIFY_TIMEOUT_SECONDS,
        )
        return await run_scoped_verification(
            self.checkout, config, [], role=self._role, is_merge_verify=self._role == 'merge',
            force_workspace=True, verify_cache=self.access, max_retries=0,
            task_id='15449', attempt_id=self._attempts,
        )

    async def recorded(self, result: VerifyResult) -> tuple[int, dict]:
        """*result*'s workflow_verify row, emitted as the task workflow emits it, and its reports
        admitted citing it; the row's id and its ``test_unit`` field."""
        event_id = self.events.emit(
            EventType.workflow_verify, task_id='15449',
            data=workflow_verify_event_data(
                result.passed, tip_sha=self.tip, base_sha=None, branch='main', result=result,
                site=VerifySite.IMPLEMENT, runner='local',
            ),
        )
        assert event_id is not None, 'the event store emitted no workflow_verify row'
        assert result.test_units is not None, 'the verify carries no test-unit record'
        await self.units.admit(result.test_units, evidence_event_id=event_id, run_id=RUN_ID)
        if self.units.filing is not None:
            await self.units.filing.settled()
        (row,) = [row for row in self.events.fetch_events_by_type(EventType.workflow_verify) if row['id'] == event_id]
        return event_id, row['data']['test_unit']
