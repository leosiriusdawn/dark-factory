"""What a collected review leaves on this workstation (plans/remote-agent-workers-prd.md §3, §4, task 15642)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Mapping

import pytest
from _agent_attempt_fakes import LOST
from _agent_recovery_rig import ControllerDied, scene
from _agent_review_scene import REVIEWED_TASK, ReviewScene, reviews
from _agent_transport_rig import OUTBOX_ENTRY, VERDICT, review_files, rig, worker_host
from _scene_git import git
from shared.cli_result import AgentResult
from shared.transcript import transcript_exists

from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    Owner,
    Settled,
)
from orchestrator.agent_charges import AttemptCharges, ChargeNotRecorded
from orchestrator.agent_collection import CollectedAttempt, ResultRefused
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_ledger import AgentLedger, Applied
from orchestrator.agent_protocol import Completed, Interrupted, Omission, OutputKind, RequestRef
from orchestrator.agent_review import workspace_of_task
from orchestrator.mcp.verdict_tools import deliver_markup_outbox

__all__ = ['reviews', 'rig', 'scene', 'worker_host']

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

S = AttemptState
ROLE = 'reviewer_comprehensive'


def _leaves(**changed: bytes | None) -> Callable[[AgentAttemptSpec], Mapping[str, bytes]]:
    """``review_files``, with its ``verdict`` or ``transcript`` replaced, or left out by None."""
    def left(spec: AgentAttemptSpec) -> Mapping[str, bytes]:
        files: dict[str, bytes | None] = dict(review_files(spec))
        for path in review_files(spec):
            if (kind := path.split('/')[0]) in changed:
                files[path] = changed[kind]
        return {path: data for path, data in files.items() if data is not None}
    return left


#: Whether transcripts are archived, as an argument of a test.
ARCHIVES = [True, pytest.param(False, marks=pytest.mark.defect('review:15642:a85d541aabc5'))]


async def _deliver(reviews: ReviewScene, record: AttemptRecord, result: CollectedAttempt, *, archives: bool = True):
    into = workspace_of_task(
        reviews.worktree_base, REVIEWED_TASK, archive_root=reviews.archive_root if archives else None)
    return await reviews.publisher().deliver(record, result, into, by=Owner.WORKFLOW)


class TestDelivering:
    @pytest.mark.parametrize('archives', ARCHIVES)
    async def test_everything_is_where_a_run_here_would_have_left_it(
        self, reviews: ReviewScene, archives: bool,
    ) -> None:
        record, result = await reviews.stored()

        delivered = await _deliver(reviews, record, result, archives=archives)

        assert (delivered.withheld, delivered.transcript_missing) == (None, None)
        assert reviews.artifacts.read_verdict(ROLE) == json.loads(VERDICT)
        assert transcript_exists(reviews.config_dir, str(record.session_id))
        assert (reviews.archived(record) is not None) is archives
        for filed in (1, 0):
            assert (await asyncio.to_thread(deliver_markup_outbox, reviews.artifacts)).filed == filed
        [leaked] = reviews.leaked()
        assert 'the leaked payload' in leaked.detail
        assert delivered.record == await reviews.scene.again(record)
        assert (delivered.record.state, delivered.record.unpublished_steps) == (S.PUBLISHING, ())

    @pytest.mark.parametrize('blocked', ['outbox', 'config dir'])
    async def test_the_verdict_appears_last(self, reviews: ReviewScene, blocked: str) -> None:
        record, result = await reviews.stored()
        if blocked == 'outbox':
            reviews.artifacts.artifact_path('markup_outbox').write_text('a file where the directory should be')
        else:
            (reviews.config_dir / 'projects').write_text('a file where the directory should be')

        with pytest.raises(OSError):
            await _deliver(reviews, record, result)

        assert reviews.artifacts.read_verdict(ROLE) is None
        assert (await reviews.scene.again(record)).is_active

    @pytest.mark.parametrize('envelope', [b'{"role": "judge", "verdict": "PASS"}', b'["PASS"]', b'PASS'])
    async def test_an_envelope_for_something_else_is_withheld(self, reviews: ReviewScene, envelope: bytes) -> None:
        reviews.scene.rig.worker.leaves = _leaves(verdict=envelope)
        await self._assert_withheld(reviews, naming='envelope')

    async def test_a_verdict_about_another_revision_than_the_checkouts_is_withheld(self, reviews: ReviewScene) -> None:
        record, result = await reviews.stored()
        git(reviews.checkout, 'commit', '-q', '--allow-empty', '-m', 'somebody went on')
        head = git(reviews.checkout, 'rev-parse', 'HEAD')

        delivered = await _deliver(reviews, record, result)

        assert head in str(delivered.withheld)
        assert reviews.artifacts.read_verdict(ROLE) is None

    async def test_an_omitted_verdict_is_withheld_for_the_workers_reason(self, reviews: ReviewScene) -> None:
        worker = reviews.scene.rig.worker
        worker.leaves = _leaves(verdict=None)
        worker.sealed_as = {
            'omissions': (Omission(kind=OutputKind.VERDICT, reason='the attempt changed lib.py'),),
            'head_sha': 'e' * 40}
        await self._assert_withheld(reviews, naming='the attempt changed lib.py')

    async def test_an_interrupted_reviewers_verdict_is_withheld_even_if_it_was_captured(
        self, reviews: ReviewScene,
    ) -> None:
        reviews.scene.rig.worker.sealed_as = {'outcome': Interrupted(reason='cancelled by the controller')}
        await self._assert_withheld(reviews, naming='cancelled by the controller')

    async def _assert_withheld(self, reviews: ReviewScene, *, naming: str) -> None:
        record, result = await reviews.stored()
        delivered = await _deliver(reviews, record, result)
        assert naming in str(delivered.withheld)
        assert reviews.artifacts.read_verdict(ROLE) is None
        assert reviews.archived(record) is not None
        assert (delivered.record.state, delivered.record.unpublished_steps) == (S.PUBLISHING, ())

    async def test_a_timed_out_reviewers_verdict_is_left_to_the_reviewer_gate(self, reviews: ReviewScene) -> None:
        late = AgentResult(success=False, output='', timed_out=True)
        reviews.scene.rig.worker.sealed_as = {'outcome': Completed(result=late)}
        delivered = await _deliver(reviews, *await reviews.stored())
        assert delivered.withheld is None
        assert reviews.artifacts.read_verdict(ROLE) == json.loads(VERDICT)

    async def test_a_missing_transcript_is_told_and_costs_nothing_else(self, reviews: ReviewScene) -> None:
        worker = reviews.scene.rig.worker
        worker.leaves = _leaves(transcript=None)
        worker.sealed_as = {'omissions': (Omission(kind=OutputKind.TRANSCRIPT, reason='it is 90 GB'),)}
        delivered = await _deliver(reviews, *await reviews.stored())
        assert delivered.transcript_missing == 'it is 90 GB'
        assert reviews.artifacts.read_verdict(ROLE) == json.loads(VERDICT)

    @pytest.mark.parametrize('path', [
        'markup_outbox/1.json', 'markup_outbox/verdict-tools/deeper/1.json', 'markup_outbox/verdict-tools',
    ])
    async def test_an_outbox_entry_that_is_no_entry_is_refused_before_anything_is_written(
        self, reviews: ReviewScene, path: str,
    ) -> None:
        reviews.scene.rig.worker.leaves = lambda spec: {
            **{name: data for name, data in review_files(spec).items() if name != OUTBOX_ENTRY}, path: b'{}'}
        record, result = await reviews.stored()

        with pytest.raises(ResultRefused, match=path):
            await _deliver(reviews, record, result)

        assert reviews.artifacts.read_verdict(ROLE) is None
        assert not transcript_exists(reviews.config_dir, str(record.session_id))
        assert reviews.archived(record) is None
        assert await reviews.scene.again(record) == record


class TestRecovering:
    async def _lost(self, reviews: ReviewScene) -> tuple[AttemptRecord, CollectedAttempt]:
        """A stored review whose workflow is gone."""
        record, result = await reviews.stored()
        return (await reviews.scene.ledger.apply(record.ref, LOST, by=Owner.RECOVERY)).record, result

    async def _assert_settled(self, reviews: ReviewScene, record: AttemptRecord) -> None:
        assert (await reviews.scene.again(record)).state is S.SETTLED
        [row] = reviews.rows()
        assert row['attempt_request_id'] == str(record.ref.request_id)

    async def test_publishes_files_charges_and_settles(self, reviews: ReviewScene) -> None:
        record, result = await self._lost(reviews)
        await reviews.publisher().publish(record, result)
        assert reviews.artifacts.read_verdict(ROLE) == json.loads(VERDICT)
        assert len(reviews.leaked()) == 1
        assert transcript_exists(reviews.config_dir, str(record.session_id))
        await self._assert_settled(reviews, record)

    @pytest.mark.parametrize('planned', [False, True])
    async def test_without_the_checkout_only_archives_and_charges(self, reviews: ReviewScene, planned: bool) -> None:
        record, result = await self._lost(reviews)
        if planned:
            class Dies(AgentLedger):
                async def apply(self, ref: RequestRef, event: AttemptEvent, *, by: Owner) -> Applied:
                    await super().apply(ref, event, by=by)
                    raise ControllerDied
            with pytest.raises(ControllerDied):
                await reviews.publisher(ledger=Dies(
                    reviews.scene.ledger.db_path, wall_time_source=reviews.scene.clock)).publish(record, result)
            record = await reviews.scene.again(record)
            assert record.unpublished_steps
        reviews.remove_the_checkout()

        await reviews.publisher().publish(record, result)

        assert not reviews.checkout.exists()
        assert reviews.archived(record) is not None
        assert reviews.artifacts.read_verdict(ROLE) is None
        assert reviews.leaked() == []
        await self._assert_settled(reviews, record)

    @pytest.mark.defect('review:15642:a85d541aabc5')
    async def test_without_the_checkout_and_the_archive_only_charges(self, reviews: ReviewScene) -> None:
        record, result = await self._lost(reviews)
        reviews.remove_the_checkout()
        stored = sorted(result.directory.rglob('*'))

        await reviews.publisher(workspace_of=lambda task_id: workspace_of_task(
            reviews.worktree_base, task_id, archive_root=None)).publish(record, result)

        assert not reviews.checkout.exists()
        assert reviews.archived(record) is None
        assert sorted(result.directory.rglob('*')) == stored
        await self._assert_settled(reviews, record)

    @pytest.mark.parametrize('dies', ['before the charge', 'after the charge', 'after the settlement'])
    async def test_an_interruption_around_the_charge_costs_one_row(self, reviews: ReviewScene, dies: str) -> None:
        record, result = await self._lost(reviews)

        class Charges(AttemptCharges):
            async def ensure(self, record: AttemptRecord, result: CollectedAttempt | None) -> None:
                if dies == 'before the charge':
                    raise ControllerDied
                await super().ensure(record, result)
                if dies == 'after the charge':
                    raise ControllerDied

        class Ledger(AgentLedger):
            async def apply(self, ref: RequestRef, event: AttemptEvent, *, by: Owner) -> Applied:
                applied = await super().apply(ref, event, by=by)
                if isinstance(event, Settled):
                    raise ControllerDied
                return applied

        ledger = Ledger(reviews.scene.ledger.db_path, wall_time_source=reviews.scene.clock)
        with pytest.raises(ControllerDied):
            await reviews.publisher(
                ledger=ledger, charges=Charges(lambda: reviews.store)).publish(record, result)
        record = await reviews.scene.again(record)
        if record.is_active:
            await reviews.publisher().publish(record, result)

        assert len(reviews.leaked()) == 1
        await self._assert_settled(reviews, record)

    async def test_an_attempt_that_cannot_be_charged_is_not_settled(self, reviews: ReviewScene) -> None:
        record, result = await self._lost(reviews)
        with pytest.raises(ChargeNotRecorded):
            await reviews.publisher(charges=AttemptCharges(lambda: None)).publish(record, result)
        assert (await reviews.scene.again(record)).state is S.PUBLISHING
        await reviews.publisher().publish(record, result)
        await self._assert_settled(reviews, record)

    async def test_a_conflict_is_journaled_and_no_error_of_the_pass(self, reviews: ReviewScene) -> None:
        record, result = await self._lost(reviews)
        verdict = reviews.artifacts.artifact_path(f'verdicts/{ROLE}.json')

        class Meddled(AgentLedger):
            async def apply(self, ref: RequestRef, event: AttemptEvent, *, by: Owner) -> Applied:
                applied = await super().apply(ref, event, by=by)
                verdict.write_text('{"role": "another"}')
                return applied

        await reviews.publisher(
            ledger=Meddled(reviews.scene.ledger.db_path, wall_time_source=reviews.scene.clock)).publish(record, result)

        held = await reviews.scene.again(record)
        assert held.state is S.HELD
        assert f'verdicts/{ROLE}.json' in held.require_hold().cause.detail
        assert verdict.read_text() == '{"role": "another"}'
        assert reviews.rows() == []
