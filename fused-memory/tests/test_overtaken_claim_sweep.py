"""One overtaken-claim sweep, end to end (PRD fused-recall-relations-and-routes C7, rows B24-B30).

C7: the job lists each project's declaring notes, judges the claims that are
due (a blocker or fix on a finished task; a file a later commit on ``main``
touched), ledgers every judgment, writes an amendment only for a kind whose
switch is on and whose adjudicator identity has a calibration record, files
its alarms, and replaces one run report.

Every sweep runs the real server over the real task store and a real git
repository (``_overtaken_claims_harness.py``), with a tmp ledger directory, a
tmp calibration file, a scripted judge, a recording alarm filer and an
injected clock. ``TestDeclaredThroughTheWriteBoundary`` judges a note the
add_memory tool stored, and ``TestAlarmsReachTheQueue`` files through the
production ``AlarmFiler`` into a real escalation queue.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_git_repos import git_stdout
from _merged_branch_repo import merge_branch_writing
from _overtaken_claims_harness import (
    JUDGE_SENTENCE,
    OTHER_PROJECT,
    PROJECT,
    ScriptedAsker,
    commit_file,
    overtaken_claims_harness,
)
from escalation.queue import EscalationQueue

from fused_memory.config.schema import OvertakenClaimsConfig, OvertakenClaimsWrites
from fused_memory.maintenance.link_adjudicator import AdjudicationFailure
from fused_memory.maintenance.link_heal_store import ToolCaller
from fused_memory.maintenance.overtaken_claim_adjudicator import (
    AdjudicatorIdentity,
    ClaimAdjudicator,
    ClaimInput,
    ClaimJudgment,
    FileMarkerItem,
    TaskLinkItem,
    configured_claim_adjudicator,
)
from fused_memory.maintenance.overtaken_claim_alarms import (
    AGENT_ROLE,
    BATCH_FAILURES_ANCHOR,
    WRITES_WITHHELD_ANCHOR,
    Alarm,
    AlarmFiler,
)
from fused_memory.maintenance.overtaken_claim_calibration import load_calibration
from fused_memory.maintenance.overtaken_claim_candidates import (
    ClaimKey,
    ClaimKind,
    ClaimVerdict,
    DeclaringNote,
    DeclaringNotesCensus,
)
from fused_memory.maintenance.overtaken_claim_file_history import FileHistory, GitFileHistory
from fused_memory.maintenance.overtaken_claim_ledger import (
    LEDGER_FILENAME,
    AmendmentClaim,
    OvertakenClaimsLedger,
    WriteOutcome,
)
from fused_memory.maintenance.overtaken_claim_server import ClaimsServer
from fused_memory.maintenance.overtaken_claim_sweep import (
    REPORT_FILENAME,
    AlarmSink,
    SweepReport,
    SweepSettings,
    run_sweep,
)
from fused_memory.maintenance.overtaken_claim_writes import CLAIM_KEY
from fused_memory.models.enums import MemoryCategory

pytestmark = pytest.mark.medium

T0 = datetime(2026, 11, 1, 12, tzinfo=UTC)
NOW = datetime(2026, 12, 1, 3, tzinfo=UTC)
NOTE_TEXT = 'The merge lane stays parked until its blocker lands.'
SENTENCE = JUDGE_SENTENCE
FILE_TEXT = 'src/a.py parses only the v1 header.'
PATH = 'src/a.py'

SHADOW = OvertakenClaimsConfig(projects=[PROJECT])
WRITING = OvertakenClaimsConfig(projects=[PROJECT], writes=OvertakenClaimsWrites(task_link=True))
FILE_WRITING = OvertakenClaimsConfig(projects=[PROJECT], writes=OvertakenClaimsWrites(file_marker=True))

Calls = list[tuple[str, dict[str, Any]]]


class RecordingHistory:
    """The real git history, recording the path and instant of each newest-commit question."""

    def __init__(self) -> None:
        self._git = GitFileHistory()
        self.asked: list[tuple[str, datetime]] = []

    async def newest_commit(self, root: Path, path: str, after: datetime) -> Any:
        self.asked.append((path, after))
        return await self._git.newest_commit(root, path, after)

    async def patch_since(self, root: Path, path: str, after: datetime, field_chars: int) -> str:
        return await self._git.patch_since(root, path, after, field_chars)


class BrokenAdjudicator:
    """The configured judge's identity, with a judging call that raises *error*."""

    def __init__(self, error: Exception) -> None:
        self._configured = configured_claim_adjudicator(SHADOW, ask=ScriptedAsker())
        self._error = error

    @property
    def identity(self) -> AdjudicatorIdentity:
        return self._configured.identity

    @property
    def invocation_run_id(self) -> str | None:
        return None

    async def __call__(self, inputs: Sequence[ClaimInput], **_hooks: Any) -> list[ClaimJudgment]:
        raise self._error


class VanishingCensus:
    """The harness census, deleting *note_id* from the store once it has listed it."""

    def __init__(self, harness: Any, note_id: str) -> None:
        self._harness = harness
        self._note_id = note_id

    async def declaring_notes(self, project_id: str) -> list[DeclaringNote]:
        listed = await self._harness.census().declaring_notes(project_id)
        self._harness.mem0.points.pop((PROJECT, self._note_id), None)
        return listed


class RecordingFiler:
    def __init__(self) -> None:
        self.alarms: list[Alarm] = []

    def __call__(self, alarm: Alarm) -> str | None:
        self.alarms.append(alarm)
        return f'esc-{len(self.alarms)}'

    @property
    def anchors(self) -> list[str]:
        return [alarm.anchor for alarm in self.alarms]


def _identity(config: OvertakenClaimsConfig) -> AdjudicatorIdentity:
    return configured_claim_adjudicator(config, ask=ScriptedAsker()).identity


def _calibration_file(
    path: Path, identity: AdjudicatorIdentity, *, kind: ClaimKind = ClaimKind.TASK_LINK,
) -> Path:
    path.write_text(json.dumps({'records': [{
        'kind': kind.value, 'model': identity.model, 'prompt_sha256': identity.prompt_sha256,
        'rated': 60, 'agreement': 0.92, 'overtaken_share': 0.4,
        'overtaken_share_band': [0.2, 0.6], 'ruled_by': 'leo', 'ruled_at': '2026-12-20',
    }]}))
    return path


class Sweeper:
    """Runs sweeps over one harness against one ledger directory."""

    def __init__(self, harness: Any, ledger_dir: Path) -> None:
        self.harness = harness
        self.ledger_dir = ledger_dir
        self.ledger = OvertakenClaimsLedger(ledger_dir / LEDGER_FILENAME)
        self.report_path = ledger_dir / REPORT_FILENAME
        self.calls: Calls = []

    def matching_record(
        self, config: OvertakenClaimsConfig, *, kind: ClaimKind = ClaimKind.TASK_LINK,
    ) -> Path:
        return _calibration_file(self.ledger_dir.parent / 'calibration.json', _identity(config), kind=kind)

    def foreign_record(self) -> Path:
        stranger = AdjudicatorIdentity(model='opus', prompt_sha256='f' * 64)
        return _calibration_file(self.ledger_dir.parent / 'calibration.json', stranger)

    async def run(
        self,
        *,
        config: OvertakenClaimsConfig = SHADOW,
        asker: ScriptedAsker | None = None,
        calibration: Path | None = None,
        filer: AlarmSink | None = None,
        now: datetime = NOW,
        clock: Callable[[], datetime] | None = None,
        dry_run: bool = False,
        history: FileHistory | None = None,
        adjudicate: ClaimAdjudicator | None = None,
        census: DeclaringNotesCensus | None = None,
        failing_tool: str | None = None,
        project_roots: Mapping[str, Path] | None = None,
    ) -> SweepReport:
        return await run_sweep(
            adjudicate=adjudicate or configured_claim_adjudicator(config, ask=asker or ScriptedAsker()),
            server=ClaimsServer(self._tool_caller(failing_tool)),
            census=census or self.harness.census(),
            history=history or GitFileHistory(),
            ledger=self.ledger,
            calibration_records=() if calibration is None else load_calibration(calibration),
            settings=SweepSettings.from_config(
                config, dry_run=dry_run,
                project_roots={PROJECT: self.harness.repo} if project_roots is None else project_roots,
            ),
            filer=filer or RecordingFiler(),
            report_path=self.report_path,
            clock=clock or (lambda: now),
        )

    def _tool_caller(self, failing_tool: str | None) -> ToolCaller:
        """The recording caller; a call to *failing_tool* raises as a dropped connection would."""
        recording = self.harness.recording_tool_caller(self.calls)

        async def call(tool: str, arguments: dict[str, Any]) -> dict[str, Any] | None:
            if tool == failing_tool:
                raise ConnectionError(f'the server dropped the {tool} call')
            return await recording(tool, arguments)

        return call

    def tools(self, name: str) -> list[dict[str, Any]]:
        return [arguments for tool, arguments in self.calls if tool == name]

    def report(self) -> dict[str, Any]:
        return json.loads(self.report_path.read_text())


@pytest_asyncio.fixture
async def harness(tmp_path, mock_config, build_memory_service):
    async with overtaken_claims_harness(tmp_path, mock_config, build_memory_service) as built:
        yield built


@pytest.fixture
def sweeper(harness, tmp_path):
    ledger_dir = tmp_path / 'reconciliation'
    ledger_dir.mkdir()
    built = Sweeper(harness, ledger_dir)
    yield built
    built.ledger.close()


async def _blocker_on_done_task(
    harness: Any,
    *,
    text: str = NOTE_TEXT,
    created_at: datetime = T0,
    category: MemoryCategory = MemoryCategory.procedural_knowledge,
    relation: str = 'blocker',
    project: str = PROJECT,
) -> tuple[str, ClaimKey]:
    task = await harness.add_task(f'unpark: {text}', project=project)
    harness.finish_task(task, how='merged', project=project)
    entity: dict[str, Any] = {'id': int(task), 'relation': relation}
    if project != PROJECT:
        entity['project_id'] = project
    note = harness.seed_note(text, [entity], created_at=created_at, category=category)
    return task, ClaimKey(PROJECT, note, ClaimKind.TASK_LINK, harness.ref(task, project=project))


def _listed(entry: dict[str, Any]) -> dict[str, Any]:
    return {name: entry[name] for name in ('note_id', 'kind', 'subject', 'verdict', 'sentence')}


class TestShadow:
    """B24: writes off, one judgment ledgered and reported, nothing written."""

    @pytest.mark.asyncio
    async def test_a_blocker_on_a_done_task_is_judged_once_and_writes_nothing(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        points_before = len(harness.mem0.points)

        first = await sweeper.run()

        [judgment] = sweeper.ledger.run_judgments(first.run_id)
        assert (judgment.key, judgment.verdict, judgment.sentence) == (
            key, ClaimVerdict.OVERTAKEN, SENTENCE,
        )
        assert len(harness.mem0.points) == points_before
        assert sweeper.tools('add_memory') == []
        assert first.complete
        report = sweeper.report()
        assert report == first.document
        assert report['run_id'] == first.run_id
        assert [_listed(entry) for entry in report['judgments']] == [{
            'note_id': key.note_id, 'kind': 'task_link', 'subject': key.subject,
            'verdict': 'overtaken', 'sentence': SENTENCE,
        }]
        assert report['standing'] == {'task_link': 'writes_off', 'file_marker': 'writes_off'}

        second = await sweeper.run(now=NOW + timedelta(days=1))

        assert sweeper.ledger.run_judgments(second.run_id) == ()
        assert sweeper.report()['run_id'] == second.run_id
        assert sweeper.report()['judgments'] == []


class TestAmendment:
    """B25: writes on and a matching calibration record add one amendment, once."""

    @pytest.mark.asyncio
    async def test_an_overtaken_verdict_amends_the_note_in_its_category(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        calibration = sweeper.matching_record(WRITING)

        first = await sweeper.run(config=WRITING, calibration=calibration)

        [arguments] = sweeper.tools('add_memory')
        assert arguments['category'] == 'procedural_knowledge'
        assert arguments['metadata']['source'] == 'overtaken_claims'
        assert arguments['content'] == SENTENCE
        [row] = sweeper.ledger.write_rows(key)
        assert row.outcome is WriteOutcome.WRITTEN
        assert first.document['standing']['task_link'] == 'allowed'
        search = await harness.tool_caller()('search', {'query': NOTE_TEXT, 'project_id': PROJECT})
        hit = next(hit for hit in search['results'] if hit['id'] == key.note_id)
        assert [entry['id'] for entry in hit['grouped']['amendments']] == [row.amendment_id]

        await sweeper.run(config=WRITING, calibration=calibration, now=NOW + timedelta(days=1))

        assert len(sweeper.tools('add_memory')) == 1
        assert len(harness.mem0.added) == 1


class TestInputMoved:
    """B26: the task reopens between judging and writing."""

    @pytest.mark.asyncio
    async def test_a_task_reopened_during_judging_is_stale_input(self, harness, sweeper):
        task, key = await _blocker_on_done_task(harness)
        asker = ScriptedAsker(during=lambda: harness.reopen_task(task))

        await sweeper.run(config=WRITING, asker=asker, calibration=sweeper.matching_record(WRITING))

        assert harness.mem0.added == []
        [row] = sweeper.ledger.write_rows(key)
        assert row.outcome is WriteOutcome.STALE_INPUT
        assert 'status' in row.detail


class TestReopen:
    """B27: a task reopened after its overtaken amendment gets one reopened amendment."""

    @pytest.mark.asyncio
    async def test_one_reopened_amendment_with_no_model_call(self, harness, sweeper):
        task, key = await _blocker_on_done_task(harness)
        calibration = sweeper.matching_record(WRITING)
        await sweeper.run(config=WRITING, calibration=calibration)
        harness.reopen_task(task)
        asker = ScriptedAsker()

        await sweeper.run(config=WRITING, asker=asker, calibration=calibration, now=NOW + timedelta(days=1))
        await sweeper.run(config=WRITING, asker=asker, calibration=calibration, now=NOW + timedelta(days=2))

        assert asker.shards == []
        overtaken, reopened = harness.mem0.added
        assert harness.payload(overtaken)[CLAIM_KEY] == 'overtaken'
        assert harness.payload(reopened)[CLAIM_KEY] == 'reopened'
        assert [row.claim for row in sweeper.ledger.amendment_history(key)] == [
            AmendmentClaim.OVERTAKEN, AmendmentClaim.REOPENED,
        ]


class TestFileMarker:
    """B28: a declared file is judged after a commit on main touches it, and not again without one."""

    @pytest.mark.asyncio
    async def test_a_file_marker_is_judged_only_after_a_commit(self, harness, sweeper):
        note = harness.seed_note(FILE_TEXT, [{'kind': 'file', 'path': PATH}], created_at=T0)
        key = ClaimKey(PROJECT, note, ClaimKind.FILE_MARKER, PATH)
        asker = ScriptedAsker(verdict=ClaimVerdict.HOLDS)

        await sweeper.run(asker=asker)
        assert asker.shards == []

        sha = harness.commit(PATH, 'v2 header\n', T0 + timedelta(days=3))
        later = await sweeper.run(asker=asker, now=NOW + timedelta(days=1))

        [item] = asker.items
        assert isinstance(item, FileMarkerItem)
        assert item.path == PATH
        assert '+v2 header' in item.diff
        [judgment] = sweeper.ledger.run_judgments(later.run_id)
        assert (judgment.key, judgment.seen, judgment.verdict) == (key, sha, ClaimVerdict.HOLDS)

        await sweeper.run(asker=asker, now=NOW + timedelta(days=2))
        assert len(asker.items) == 1

    @pytest.mark.asyncio
    async def test_a_marker_that_cannot_be_due_asks_git_nothing(self, harness, sweeper):
        harness.seed_note(FILE_TEXT, [{'kind': 'file', 'path': PATH}], created_at=T0)
        harness.commit(PATH, 'v2 header\n', T0 + timedelta(days=3))
        await sweeper.run()
        history = RecordingHistory()

        await sweeper.run(history=history, now=NOW + timedelta(days=1))

        assert history.asked == []


async def _declared_through_the_tools(harness: Any) -> tuple[ClaimKey, datetime]:
    """A task landed by a real merge and closed through set_task_status, then a note written
    through add_memory declaring it a blocker and declaring PATH; the note's task-link key and
    its stored created_at."""
    task = await harness.add_task('Unpark the merge lane')
    merge = merge_branch_writing(harness.repo, f'task/{task}', ['src/unpark.py'])
    closed = await harness.stack.call('set_task_status', {
        'project_root': harness.root, 'id': task, 'status': 'done',
        'done_provenance': {'kind': 'merged', 'commit': merge}, 'agent_id': 'orchestrator',
    })
    assert 'error' not in closed, closed
    written = await harness.stack.call('add_memory', {
        'content': NOTE_TEXT, 'category': 'observations_and_summaries', 'project_id': PROJECT,
        'agent_id': 'claude-task-12467',
        'entities': [{'id': int(task), 'relation': 'blocker'}, {'kind': 'file', 'path': PATH}],
    })
    assert 'error' not in written, written
    [note] = written['memory_ids']
    created_at = datetime.fromisoformat(harness.payload(note)['created_at'])
    return ClaimKey(PROJECT, note, ClaimKind.TASK_LINK, harness.ref(task)), created_at


class TestDeclaredThroughTheWriteBoundary:
    """B24, B25 and B28 over a note the add_memory tool stored, about a task closed through set_task_status.

    The note's created_at is the real write time, so every clock here is read from now.
    """

    @pytest.mark.asyncio
    async def test_shadow_judges_the_stored_task_link_then_the_file_after_a_commit(self, harness, sweeper):
        key, created_at = await _declared_through_the_tools(harness)
        now = datetime.now(UTC)

        first = await sweeper.run(now=now)

        [judgment] = sweeper.ledger.run_judgments(first.run_id)
        assert (judgment.key, judgment.verdict, judgment.sentence) == (key, ClaimVerdict.OVERTAKEN, SENTENCE)
        assert sweeper.tools('add_memory') == []
        assert [_listed(entry) for entry in sweeper.report()['judgments']] == [{
            'note_id': key.note_id, 'kind': 'task_link', 'subject': key.subject,
            'verdict': 'overtaken', 'sentence': SENTENCE,
        }]

        sha = harness.commit(PATH, 'v2 header\n', created_at + timedelta(minutes=1))
        later = await sweeper.run(now=now + timedelta(days=1))

        [marker] = sweeper.ledger.run_judgments(later.run_id)
        assert (marker.key, marker.seen) == (ClaimKey(PROJECT, key.note_id, ClaimKind.FILE_MARKER, PATH), sha)

    @pytest.mark.asyncio
    async def test_writing_amends_the_stored_note_once_in_its_category(self, harness, sweeper):
        key, _created_at = await _declared_through_the_tools(harness)
        calibration = sweeper.matching_record(WRITING)
        now = datetime.now(UTC)

        await sweeper.run(config=WRITING, calibration=calibration, now=now)

        [arguments] = sweeper.tools('add_memory')
        assert arguments['category'] == 'observations_and_summaries'
        assert arguments['metadata']['source'] == 'overtaken_claims'
        [row] = sweeper.ledger.write_rows(key)
        assert row.outcome is WriteOutcome.WRITTEN
        search = await harness.tool_caller()('search', {'query': NOTE_TEXT, 'project_id': PROJECT})
        hit = next(hit for hit in search['results'] if hit['id'] == key.note_id)
        assert [entry['id'] for entry in hit['grouped']['amendments']] == [row.amendment_id]

        await sweeper.run(config=WRITING, calibration=calibration, now=now + timedelta(days=1))

        assert len(sweeper.tools('add_memory')) == 1


async def _storm(harness: Any, sweeper: Sweeper, filer: AlarmSink) -> tuple[list[ClaimKey], SweepReport]:
    """Three due blockers, one per shard, judged by a failing judge with a failure streak of two."""
    keys = [
        (await _blocker_on_done_task(harness, text=f'Lane {n} waits on its blocker.',
                                     created_at=T0 + timedelta(hours=n)))[1]
        for n in range(3)
    ]
    config = OvertakenClaimsConfig(projects=[PROJECT], shard_size=1, shard_failure_streak=2)
    return keys, await sweeper.run(config=config, asker=ScriptedAsker(fail=True), filer=filer)


async def _identity_unmatched(harness: Any, sweeper: Sweeper, filer: AlarmSink) -> tuple[ClaimKey, SweepReport]:
    """A due blocker swept with writes on and a calibration record of another identity."""
    _task, key = await _blocker_on_done_task(harness)
    return key, await sweeper.run(config=WRITING, calibration=sweeper.foreign_record(), filer=filer)


class TestStorm:
    """B29: failing judge calls stop the run with one batch-failure alarm."""

    @pytest.mark.asyncio
    async def test_failed_batches_file_one_alarm_and_ledger_typed_failures(self, harness, sweeper):
        filer = RecordingFiler()

        keys, report = await _storm(harness, sweeper, filer)

        assert filer.anchors == [BATCH_FAILURES_ANCHOR]
        judgments = sweeper.ledger.run_judgments(report.run_id)
        assert [(judgment.key, judgment.failure) for judgment in judgments] == [
            (keys[0], AdjudicationFailure.CLI_FAILED),
            (keys[1], AdjudicationFailure.CLI_FAILED),
            (keys[2], AdjudicationFailure.NOT_ATTEMPTED),
        ]
        assert all(judgment.verdict is None for judgment in judgments)
        assert not report.complete


class TestIdentityChanged:
    """B30: writes on, but the calibration record holds another identity."""

    @pytest.mark.asyncio
    async def test_an_overtaken_verdict_is_withheld_and_alarmed(self, harness, sweeper):
        filer = RecordingFiler()

        key, report = await _identity_unmatched(harness, sweeper, filer)

        assert harness.mem0.added == []
        [row] = sweeper.ledger.write_rows(key)
        assert row.outcome is WriteOutcome.WITHHELD
        assert filer.anchors == [WRITES_WITHHELD_ANCHOR]
        assert report.document['standing']['task_link'] == 'identity_unmatched'


def _pending_alarms(project_root: Path, anchor: str) -> list[Any]:
    return EscalationQueue(project_root / 'data' / 'escalations').get_by_task(
        anchor, status='pending', agent_role=AGENT_ROLE,
    )


class TestAlarmsReachTheQueue:
    """B29 and B30 through the production ``AlarmFiler``, read back from a real escalation queue."""

    @pytest.mark.asyncio
    async def test_a_storm_files_one_level_1_batch_failure_escalation(self, harness, sweeper, tmp_path):
        await _storm(harness, sweeper, AlarmFiler(str(tmp_path)))

        [record] = _pending_alarms(tmp_path, BATCH_FAILURES_ANCHOR)
        assert record.level == 1

    @pytest.mark.asyncio
    async def test_a_withheld_write_files_one_level_1_escalation(self, harness, sweeper, tmp_path):
        await _identity_unmatched(harness, sweeper, AlarmFiler(str(tmp_path)))

        [record] = _pending_alarms(tmp_path, WRITES_WITHHELD_ANCHOR)
        assert record.level == 1


def _outcomes(sweeper: Sweeper, key: ClaimKey) -> list[WriteOutcome]:
    return [row.outcome for row in sweeper.ledger.write_rows(key)]


class TestUnlandedOvertakenWrite:
    """An overtaken verdict a writing run tried to write, and whose amendment did not land, stays pending."""

    @pytest.mark.defect('followup:12466:failed-write-retry')
    @pytest.mark.asyncio
    async def test_a_failed_write_is_written_on_the_next_run(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        calibration = sweeper.matching_record(WRITING)

        first = await sweeper.run(config=WRITING, calibration=calibration, failing_tool='add_memory')

        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED]
        assert not first.complete

        asker = ScriptedAsker()
        second = await sweeper.run(
            config=WRITING, asker=asker, calibration=calibration, now=NOW + timedelta(days=1),
        )

        assert asker.shards == []
        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED, WriteOutcome.WRITTEN]
        [amendment] = harness.mem0.added
        assert harness.payload(amendment)['data'] == SENTENCE
        assert second.complete
        [retried] = second.document['retried']
        assert (retried['note_id'], retried['kind'], retried['subject']) == (
            key.note_id, 'task_link', key.subject,
        )
        assert retried['write']['outcome'] == 'written'

    @pytest.mark.defect('followup:12466:failed-write-retry')
    @pytest.mark.asyncio
    async def test_a_withheld_write_is_written_once_its_identity_is_calibrated(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        await sweeper.run(config=WRITING, calibration=sweeper.foreign_record())
        assert _outcomes(sweeper, key) == [WriteOutcome.WITHHELD]

        await sweeper.run(config=WRITING, calibration=sweeper.foreign_record(), now=NOW + timedelta(days=1))

        assert _outcomes(sweeper, key) == [WriteOutcome.WITHHELD]
        assert harness.mem0.added == []

        asker = ScriptedAsker()
        await sweeper.run(
            config=WRITING, asker=asker, calibration=sweeper.matching_record(WRITING),
            now=NOW + timedelta(days=2),
        )

        assert asker.shards == []
        assert _outcomes(sweeper, key) == [WriteOutcome.WITHHELD, WriteOutcome.WRITTEN]
        assert len(harness.mem0.added) == 1

    @pytest.mark.defect('followup:12466:failed-write-retry')
    @pytest.mark.asyncio
    async def test_a_stale_input_write_is_judged_again(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        calibration = sweeper.matching_record(WRITING)
        rewriting = ScriptedAsker(
            during=lambda: harness.rewrite_note(key.note_id, 'The merge lane waits on a new blocker.'),
        )

        await sweeper.run(config=WRITING, asker=rewriting, calibration=calibration)

        [row] = sweeper.ledger.write_rows(key)
        assert row.outcome is WriteOutcome.STALE_INPUT
        assert 'note_sha256' in row.detail

        asker = ScriptedAsker()
        second = await sweeper.run(
            config=WRITING, asker=asker, calibration=calibration, now=NOW + timedelta(days=1),
        )

        assert len(asker.items) == 1
        assert [judgment.key for judgment in sweeper.ledger.run_judgments(second.run_id)] == [key]
        assert _outcomes(sweeper, key) == [WriteOutcome.STALE_INPUT, WriteOutcome.WRITTEN]


def _file_marker_after_a_commit(harness: Any) -> tuple[ClaimKey, str]:
    """A note declaring PATH, and the sha of a later commit on main that touches it."""
    note = harness.seed_note(FILE_TEXT, [{'kind': 'file', 'path': PATH}], created_at=T0)
    sha = harness.commit(PATH, 'v2 header\n', T0 + timedelta(days=3))
    return ClaimKey(PROJECT, note, ClaimKind.FILE_MARKER, PATH), sha


class TestUnlandedFileMarkerWrite:
    """The same rule for a file marker, whose judged input the retry rebuilds from the ledger."""

    @pytest.mark.asyncio
    async def test_a_failed_write_is_written_again_asking_git_only_to_re_read(self, harness, sweeper):
        key, _sha = _file_marker_after_a_commit(harness)
        calibration = sweeper.matching_record(FILE_WRITING, kind=ClaimKind.FILE_MARKER)

        await sweeper.run(config=FILE_WRITING, calibration=calibration, failing_tool='add_memory')

        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED]

        asker = ScriptedAsker()
        history = RecordingHistory()
        second = await sweeper.run(
            config=FILE_WRITING, asker=asker, calibration=calibration, history=history,
            now=NOW + timedelta(days=1),
        )

        assert asker.shards == []
        assert history.asked == [(PATH, T0)]
        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED, WriteOutcome.WRITTEN]
        [amendment] = harness.mem0.added
        assert harness.payload(amendment)['data'] == SENTENCE
        assert second.complete

    @pytest.mark.asyncio
    async def test_a_stale_input_write_is_judged_again_on_the_same_commit(self, harness, sweeper):
        key, sha = _file_marker_after_a_commit(harness)
        calibration = sweeper.matching_record(FILE_WRITING, kind=ClaimKind.FILE_MARKER)
        rewriting = ScriptedAsker(
            during=lambda: harness.rewrite_note(key.note_id, 'src/a.py parses the v2 header too.'),
        )

        await sweeper.run(config=FILE_WRITING, asker=rewriting, calibration=calibration)

        [row] = sweeper.ledger.write_rows(key)
        assert row.outcome is WriteOutcome.STALE_INPUT
        assert 'note_sha256' in row.detail

        asker = ScriptedAsker()
        second = await sweeper.run(
            config=FILE_WRITING, asker=asker, calibration=calibration, now=NOW + timedelta(days=1),
        )

        assert len(asker.items) == 1
        [judgment] = sweeper.ledger.run_judgments(second.run_id)
        assert (judgment.key, judgment.seen) == (key, sha)
        assert _outcomes(sweeper, key) == [WriteOutcome.STALE_INPUT, WriteOutcome.WRITTEN]


class TestWriteRetryLimits:
    """Where writing an unlanded overtaken verdict again stops."""

    @pytest.mark.asyncio
    async def test_a_write_failing_every_time_is_given_up_after_max_write_attempts(
        self, harness, sweeper,
    ):
        _task, key = await _blocker_on_done_task(harness)
        config = WRITING.model_copy(update={'max_write_attempts': 2})
        calibration = sweeper.matching_record(config)

        await sweeper.run(config=config, calibration=calibration, failing_tool='add_memory')
        asker = ScriptedAsker()
        second = await sweeper.run(
            config=config, asker=asker, calibration=calibration, failing_tool='add_memory',
            now=NOW + timedelta(days=1),
        )

        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED, WriteOutcome.FAILED]
        assert asker.shards == []
        assert not second.complete
        [retried] = second.document['retried']
        assert retried['write']['outcome'] == 'failed'
        assert second.document['counts']['retried'] == {'failed': 1}

        third = await sweeper.run(
            config=config, asker=asker, calibration=calibration, now=NOW + timedelta(days=2),
        )

        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED, WriteOutcome.FAILED]
        assert harness.mem0.added == []
        assert asker.shards == []
        assert third.document['counts']['writes_given_up'] == 1
        assert third.complete

    @pytest.mark.asyncio
    async def test_a_retry_under_a_changed_judge_is_judged_again(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        await sweeper.run(
            config=WRITING, calibration=sweeper.matching_record(WRITING), failing_tool='add_memory',
        )
        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED]
        sonnet = WRITING.model_copy(update={'adjudicator_model': 'sonnet'})
        calibration = sweeper.matching_record(sonnet)

        asker = ScriptedAsker()
        await sweeper.run(config=sonnet, asker=asker, calibration=calibration, now=NOW + timedelta(days=1))

        assert asker.shards == []
        assert harness.mem0.added == []
        failed, stale = sweeper.ledger.write_rows(key)
        assert (failed.outcome, stale.outcome) == (WriteOutcome.FAILED, WriteOutcome.STALE_INPUT)
        assert 'identity' in stale.detail

        third = await sweeper.run(
            config=sonnet, asker=asker, calibration=calibration, now=NOW + timedelta(days=2),
        )

        assert [judgment.key for judgment in sweeper.ledger.run_judgments(third.run_id)] == [key]
        assert _outcomes(sweeper, key)[-1] is WriteOutcome.WRITTEN
        assert len(harness.mem0.added) == 1

    @pytest.mark.asyncio
    async def test_a_dry_run_retries_nothing(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        calibration = sweeper.matching_record(WRITING)
        await sweeper.run(config=WRITING, calibration=calibration, failing_tool='add_memory')

        await sweeper.run(
            config=WRITING, calibration=calibration, dry_run=True, now=NOW + timedelta(days=1),
        )

        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED]
        assert harness.mem0.added == []

        await sweeper.run(config=WRITING, calibration=calibration, now=NOW + timedelta(days=2))

        assert _outcomes(sweeper, key) == [WriteOutcome.FAILED, WriteOutcome.WRITTEN]
        assert len(harness.mem0.added) == 1


class TestRunRecord:
    @pytest.mark.asyncio
    async def test_the_report_records_when_the_run_finished(self, harness, sweeper):
        await _blocker_on_done_task(harness)
        readings = [NOW, NOW + timedelta(minutes=40)]

        report = await sweeper.run(clock=lambda: readings.pop(0) if len(readings) > 1 else readings[0])

        assert report.document['started_at'] == NOW.isoformat()
        assert report.document['finished_at'] == (NOW + timedelta(minutes=40)).isoformat()

    @pytest.mark.asyncio
    async def test_a_run_that_breaks_still_replaces_the_report_marked_incomplete(self, harness, sweeper):
        await _blocker_on_done_task(harness)
        await sweeper.run()
        await _blocker_on_done_task(harness, text='A second lane waits on its blocker.')

        with pytest.raises(sqlite3.OperationalError):
            await sweeper.run(
                adjudicate=BrokenAdjudicator(sqlite3.OperationalError('database is locked')),
                now=NOW + timedelta(days=1),
            )

        report = sweeper.report()
        assert report['complete'] is False
        assert report['started_at'] == (NOW + timedelta(days=1)).isoformat()
        assert report['aborted'] == 'OperationalError: database is locked'


class TestIncompleteRuns:
    """A read that gets no answer is listed under ``unread`` and leaves the run incomplete."""

    @pytest.mark.asyncio
    async def test_a_root_with_no_main_leaves_its_file_claims_unread(self, harness, sweeper, tmp_path):
        trunk_only = tmp_path / 'trunk-only'
        trunk_only.mkdir()
        git_stdout(trunk_only, 'init', '-q', '-b', 'trunk')
        commit_file(trunk_only, PATH, 'v2 header\n', T0 + timedelta(days=3))
        harness.seed_note(FILE_TEXT, [{'kind': 'file', 'path': PATH}], created_at=T0)
        asker = ScriptedAsker()

        report = await sweeper.run(asker=asker, project_roots={PROJECT: trunk_only})

        assert asker.items == []
        [unread] = report.document['unread']
        assert (unread['project_id'], unread['subject']) == (PROJECT, PATH)
        assert 'main' in unread['reason']
        assert not report.complete
        assert report.document['complete'] is False

    @pytest.mark.asyncio
    async def test_task_facts_that_cannot_be_read_leave_the_links_unjudged(self, harness, sweeper):
        await _blocker_on_done_task(harness)
        asker = ScriptedAsker()

        report = await sweeper.run(asker=asker, failing_tool='get_task_facts')

        assert asker.items == []
        [unread] = report.document['unread']
        assert (unread['project_id'], unread['subject']) == (PROJECT, 'task facts')
        assert 'ConnectionError' in unread['reason']
        assert not report.complete

    @pytest.mark.asyncio
    async def test_a_project_with_no_root_counts_its_file_claims_unjudged(self, harness, sweeper):
        harness.seed_note(FILE_TEXT, [{'kind': 'file', 'path': PATH}], created_at=T0)
        harness.commit(PATH, 'v2 header\n', T0 + timedelta(days=3))
        asker = ScriptedAsker()

        report = await sweeper.run(asker=asker, project_roots={})

        assert asker.items == []
        assert report.document['file_markers_without_root'] == {PROJECT: 1}
        assert report.document['unread'] == []

    @pytest.mark.asyncio
    async def test_a_note_deleted_after_the_census_is_skipped_not_judged(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        asker = ScriptedAsker()

        report = await sweeper.run(asker=asker, census=VanishingCensus(harness, key.note_id))

        assert asker.items == []
        assert report.document['counts']['due'] == 1
        assert report.document['counts']['judged'] == 0
        assert sweeper.ledger.run_judgments(report.run_id) == ()
        assert report.complete


class TestCap:
    @pytest.mark.asyncio
    async def test_the_older_note_is_judged_and_the_rest_is_backlog(self, harness, sweeper):
        _older_task, older = await _blocker_on_done_task(harness, text='The older claim.', created_at=T0)
        await _blocker_on_done_task(harness, text='The newer claim.', created_at=T0 + timedelta(days=1))
        config = OvertakenClaimsConfig(projects=[PROJECT], max_adjudications_per_run=1)

        report = await sweeper.run(config=config)

        assert [judgment.key for judgment in sweeper.ledger.run_judgments(report.run_id)] == [older]
        assert report.document['backlog'] == {'task_link': 1, 'file_marker': 0}
        assert sweeper.ledger.recent_backlogs(ClaimKind.TASK_LINK, 1) == [1]


class TestDryRun:
    @pytest.mark.asyncio
    async def test_a_dry_run_writes_nothing_even_when_it_may(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)

        report = await sweeper.run(
            config=WRITING, calibration=sweeper.matching_record(WRITING), dry_run=True,
        )

        assert harness.mem0.added == []
        assert sweeper.tools('add_memory') == []
        assert sweeper.ledger.write_rows(key) == ()
        assert report.document['dry_run'] is True
        [judgment] = sweeper.ledger.run_judgments(report.run_id)
        assert judgment.verdict is ClaimVerdict.OVERTAKEN

    @pytest.mark.asyncio
    async def test_a_dry_run_leaves_the_claim_due_for_the_next_run(self, harness, sweeper):
        _task, key = await _blocker_on_done_task(harness)
        calibration = sweeper.matching_record(WRITING)
        await sweeper.run(config=WRITING, calibration=calibration, dry_run=True)

        later = await sweeper.run(config=WRITING, calibration=calibration, now=NOW + timedelta(days=1))

        assert [judgment.key for judgment in sweeper.ledger.run_judgments(later.run_id)] == [key]
        [row] = sweeper.ledger.write_rows(key)
        assert row.outcome is WriteOutcome.WRITTEN


class TestCrossProject:
    @pytest.mark.asyncio
    async def test_a_link_to_another_projects_task_is_read_with_the_home_links(self, harness, sweeper):
        _home_task, home = await _blocker_on_done_task(harness, text='The home claim.')
        _foreign_task, foreign = await _blocker_on_done_task(
            harness, text='The foreign claim.', relation='fix', project=OTHER_PROJECT,
            created_at=T0 + timedelta(hours=1),
        )
        asker = ScriptedAsker()

        report = await sweeper.run(asker=asker)

        assert foreign.subject.startswith(f'{OTHER_PROJECT}:')
        [facts_call] = sweeper.tools('get_task_facts')
        assert set(facts_call['refs']) == {home.subject, foreign.subject}
        judged = sweeper.ledger.run_judgments(report.run_id)
        assert [judgment.key for judgment in judged] == [home, foreign]
        titles = [item.task_title for item in asker.items if isinstance(item, TaskLinkItem)]
        assert titles == ['unpark: The home claim.', 'unpark: The foreign claim.']
