"""A crash-recovered plan never outranks a ruling resolved after its confirmation (task 7708).

Startup crash recovery hands a workflow the plan it found on disk as a
``'recovered'`` initial plan (``harness.py``). Adopting a confirmed one goes
straight to EXECUTE, past every plan gate, so a ruling resolved after the plan
was confirmed reached no architect (task 787). Driven through the public
``TaskWorkflow.run()``.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _info_l0_router_fixtures import TASK_ID
from _info_l0_router_fixtures import assignment as _assignment
from _workflow_helpers import PLAN, AgentStub, FakeBriefing
from _workflow_run import WorkflowRun
from escalation.models import Escalation
from shared.cli_result import AgentResult
from shared.task_text_fingerprint import task_text_fingerprint

from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.escalation_rulings import Ruling
from orchestrator.event_store import EventType
from orchestrator.review_lineage import RetiredReview
from orchestrator.superseded_plan import SupersededPlan
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

_STALE_SESSION = 'stale-sess'
_CONFIRMED_AFTER_THE_RULING = '2099-01-01T00:00:00+00:00'


def _confirmed_before_the_ruling() -> str:
    return (datetime.now(UTC) - timedelta(hours=1)).isoformat()


class _ArchitectSideRecorder(FakeBriefing):
    """Canned prompts that record each architect-side build: (builder, ruling ids, superseded plan)."""

    def __init__(self) -> None:
        self.built: list[tuple[str, tuple[str, ...], SupersededPlan | None]] = []

    async def build_architect_prompt(
        self, task: dict, worktree=None, context: str | None = None,
        *, include_prior_proposals: bool = False,
        committed_work: list[dict] | None = None,
        rulings: Sequence[Ruling] = (),
        retired_reviews: Sequence[RetiredReview] = (),
        superseded_plan: SupersededPlan | None = None,
    ) -> str:
        self.built.append((
            'build_architect_prompt', tuple(r.escalation_id for r in rulings), superseded_plan,
        ))
        return await super().build_architect_prompt(task, worktree, context)

    async def build_revalidation_prompt(
        self, task: dict, existing_plan: dict, changed_files: list,
        worktree=None, context: str | None = None, *, text_drift=None,
        integrity_refusal=None, rulings: Sequence[Ruling] = (),
        retired_reviews: Sequence[RetiredReview] = (),
    ) -> str:
        self.built.append(('build_revalidation_prompt', tuple(r.escalation_id for r in rulings), None))
        return await super().build_revalidation_prompt(task, existing_plan, changed_files, worktree, context)


class _ResumeRecordingStub(AgentStub):
    """AgentStub that also records each invocation's (role, resume_session_id)."""

    def __init__(self) -> None:
        super().__init__()
        self.resumes: list[tuple[str, str | None]] = []

    async def invoke_agent(self, prompt: str, system_prompt: str, cwd: Path, *args, **kwargs) -> AgentResult:
        self.resumes.append((self._detect_role(system_prompt), kwargs.get('resume_session_id')))
        return await super().invoke_agent(prompt, system_prompt, cwd, *args, **kwargs)


class _RecoveredRun(WorkflowRun[_ArchitectSideRecorder]):
    def __init__(self, tmp_path: Path, monkeypatch, *, confirmed_at: str, stamped: bool = True) -> None:
        self.stub = _ResumeRecordingStub()
        assignment = _assignment()
        super().__init__(
            tmp_path, monkeypatch, self.stub, _ArchitectSideRecorder(), assignment,
            briefing=ReviewBriefing.DIFF_ONLY, router_enabled=True,
            resume_session_id={'session_id': _STALE_SESSION, 'role': 'implementer'},
        )
        # Its done test step's file is left out of `files`: no commit on the
        # fresh branch touches it, so the plan-files gate would block the run.
        done, pending = PLAN['steps']
        self.workflow.initial_plan = {
            **PLAN, 'task_id': TASK_ID, '_session_id': 'old', '_finalized_at': confirmed_at,
            'files': ['lib.py'],
            'steps': [{**done, 'status': 'done', 'commit': 'a' * 40}, dict(pending)],
        }
        if stamped:
            task = assignment.task
            self.workflow.initial_plan['_task_text_fp'] = task_text_fingerprint(
                task.get('description'), task.get('details'),
            )
        self.workflow.initial_plan_origin = 'recovered'

    def resolve_a_ruling(self, *, replan: bool) -> str:
        ruling = Escalation(
            id=self.queue.make_id(TASK_ID), task_id=TASK_ID, agent_role='implementer',
            severity='blocking', category='design_concern', level=2,
            summary='keep or drop the solver wrap?',
        )
        self.queue.submit(ruling)
        self.queue.resolve(
            ruling.id, 'DROP the solver wrap', resolved_by='interactive',
            resolution_class='actionable', resolution_action='restart', replan=replan,
        )
        return ruling.id

    def superseded_archive(self) -> list[Path]:
        assert self.workflow.artifacts is not None
        archive = self.workflow.artifacts.task_root / 'superseded-plans'
        return sorted(archive.iterdir()) if archive.is_dir() else []

    def demoted(self) -> list[list[str]]:
        rows = self.event_store.fetch_events_by_type(EventType.recovered_plan_demoted)
        return [row['data']['escalation_ids'] for row in rows]

    def stale_resume_attempts(self) -> list[str]:
        """Each role that tried to resume the stale session: passed it to the CLI, or had it vetoed pre-flight for want of a transcript."""
        passed = [role for role, session in self.stub.resumes if session == _STALE_SESSION]
        vetoed = [
            row['data']['role']
            for row in self.event_store.fetch_events_by_type(EventType.session_resume_failed)
            if row['data'].get('session_id') == _STALE_SESSION
        ]
        return passed + vetoed


@pytest.mark.asyncio
class TestARecoveredPlanAndTheRulingsSinceItsConfirmation:
    async def test_a_replan_ruling_supersedes_the_recovered_plan(self, tmp_path, monkeypatch):
        run = _RecoveredRun(tmp_path, monkeypatch, confirmed_at=_confirmed_before_the_ruling())
        ruling_id = run.resolve_a_ruling(replan=True)

        outcome = await run.run()

        assert outcome == WorkflowOutcome.DONE
        [(builder, _, superseded)] = run.briefing.built
        assert builder == 'build_architect_prompt'
        assert superseded is not None and superseded.ruling.escalation_id == ruling_id
        [archived] = run.superseded_archive()
        assert ruling_id in archived.name
        assert archived == superseded.archived_as
        assert run.demoted() == [[ruling_id]]
        assert run.stale_resume_attempts() == []

    async def test_a_plain_restart_ruling_reaches_the_architect_and_archives_nothing(
        self, tmp_path, monkeypatch,
    ):
        run = _RecoveredRun(tmp_path, monkeypatch, confirmed_at=_confirmed_before_the_ruling())
        ruling_id = run.resolve_a_ruling(replan=False)

        await run.run()

        [(builder, rulings, superseded)] = run.briefing.built
        assert builder == 'build_architect_prompt'
        assert ruling_id in rulings
        assert superseded is None
        assert run.superseded_archive() == []
        assert run.demoted() == [[ruling_id]]
        assert run.stale_resume_attempts() == []

    async def test_an_unstamped_recovered_plan_is_still_demoted_by_a_later_ruling(
        self, tmp_path, monkeypatch,
    ):
        run = _RecoveredRun(
            tmp_path, monkeypatch, confirmed_at=_confirmed_before_the_ruling(), stamped=False,
        )
        ruling_id = run.resolve_a_ruling(replan=False)

        await run.run()

        assert run.demoted() == [[ruling_id]]
        assert run.stale_resume_attempts() == []

    @pytest.mark.defect('7119-S1')
    async def test_a_text_drifted_recovered_plan_drops_its_resume_without_any_ruling(
        self, tmp_path, monkeypatch,
    ):
        run = _RecoveredRun(
            tmp_path, monkeypatch, confirmed_at=_CONFIRMED_AFTER_THE_RULING, stamped=False,
        )

        await run.run()

        assert run.demoted() == []
        assert run.stale_resume_attempts() == []

    async def test_a_plan_confirmed_after_the_ruling_is_used_as_is(self, tmp_path, monkeypatch):
        run = _RecoveredRun(tmp_path, monkeypatch, confirmed_at=_CONFIRMED_AFTER_THE_RULING)
        run.resolve_a_ruling(replan=True)

        outcome = await run.run()

        assert outcome == WorkflowOutcome.DONE
        assert run.briefing.built == []
        assert run.demoted() == []
        assert run.superseded_archive() == []
        assert run.stale_resume_attempts() == ['implementer'], (
            'the adopted plan keeps its pending resume, so the probe above sees an attempt'
        )
