"""The overtaken-claim write path (PRD fused-recall-relations-and-routes C7, "Writes").

C7: immediately before a write the job re-reads what was judged and writes
nothing if it changed (``stale_input``); an ``overtaken`` verdict adds one
amendment through ``add_memory`` in the parent's own notes category, carrying
only the judge's sentence; an amendment already on the parent from a crashed
run is adopted, never written twice; a task seen unfinished after an
overtaken amendment gets a fixed-sentence amendment, with no model call.

Every write runs the real server over the real task store and a real git
repository (``_overtaken_claims_harness.py``), with a tmp ledger.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio
from _code_writer_links import assert_writes_c5, subject_task
from _overtaken_claims_harness import PROJECT, as_service_write, overtaken_claims_harness

from fused_memory.maintenance.link_heal_store import ToolCaller, text_sha256
from fused_memory.maintenance.overtaken_claim_candidates import ClaimKey, ClaimKind
from fused_memory.maintenance.overtaken_claim_file_history import GitFileHistory
from fused_memory.maintenance.overtaken_claim_ledger import (
    LEDGER_FILENAME,
    AmendmentClaim,
    OvertakenClaimsLedger,
    WriteOutcome,
)
from fused_memory.maintenance.overtaken_claim_server import AmendmentRequest, ClaimsServer
from fused_memory.maintenance.overtaken_claim_writes import (
    AGENT_ID,
    CLAIM_KEY,
    NOTE_KEY,
    REOPENED_SENTENCE,
    JudgedCommit,
    JudgedInput,
    JudgedTaskFacts,
    write_overtaken,
    write_reopened,
)
from fused_memory.models.enums import MemoryCategory

pytestmark = pytest.mark.medium

T0 = datetime(2026, 11, 1, 12, tzinfo=UTC)
NOW = datetime(2026, 12, 1, 3, tzinfo=UTC)
MERGE = 'b' * 40
NOTE_TEXT = 'The merge lane stays parked until its fix lands.'
SENTENCE = 'The parked merge lane this note describes was released by its fix.'
FILE_TEXT = 'src/a.py parses only the v1 header.'
FILE_SENTENCE = 'The parser in src/a.py now reads the v2 header as well.'
PATH = 'src/a.py'


@pytest_asyncio.fixture
async def harness(tmp_path, mock_config, build_memory_service):
    async with overtaken_claims_harness(tmp_path, mock_config, build_memory_service) as built:
        yield built


@pytest.fixture
def ledger(tmp_path):
    opened = OvertakenClaimsLedger(tmp_path / LEDGER_FILENAME)
    yield opened
    opened.close()


async def _finished_task_note(
    harness,
    *,
    category: MemoryCategory = MemoryCategory.observations_and_summaries,
    parent: str | None = None,
) -> tuple[str, str]:
    task = await harness.add_task('fix the lane')
    harness.finish_task(task, how='merged', commit=MERGE)
    note = harness.seed_note(
        NOTE_TEXT, [{'id': int(task), 'relation': 'fix'}],
        created_at=T0, category=category, parent=parent,
    )
    return task, note


def _task_judged(harness, note: str, task: str) -> JudgedInput:
    return JudgedInput(
        key=ClaimKey(PROJECT, note, ClaimKind.TASK_LINK, harness.ref(task)),
        note_sha256=text_sha256(NOTE_TEXT),
        seen=JudgedTaskFacts(status='done', finished_how='merged'),
        sentence=SENTENCE,
    )


def _file_judged(harness, note: str, sha: str) -> JudgedInput:
    return JudgedInput(
        key=ClaimKey(PROJECT, note, ClaimKind.FILE_MARKER, PATH),
        note_sha256=text_sha256(FILE_TEXT),
        seen=JudgedCommit(project_root=harness.repo, after=T0, sha=sha),
        sentence=FILE_SENTENCE,
    )


async def _overtaken(harness, ledger, judged: JudgedInput, *, caller: ToolCaller | None = None):
    run_id = ledger.begin_run(started_at=NOW)
    server = ClaimsServer(caller or harness.tool_caller())
    return await write_overtaken(server, ledger, GitFileHistory(), judged, run_id=run_id, now=NOW)


async def _reopened(harness, ledger, key: ClaimKey, *, caller: ToolCaller | None = None, at=NOW):
    run_id = ledger.begin_run(started_at=at)
    server = ClaimsServer(caller or harness.tool_caller())
    return await write_reopened(server, ledger, key, run_id=run_id, now=at)


def _added(calls: list[tuple[str, dict[str, Any]]]) -> list[dict[str, Any]]:
    return [arguments for tool, arguments in calls if tool == 'add_memory']


def _rows(ledger, key: ClaimKey) -> list[tuple[WriteOutcome, str | None]]:
    return [(row.outcome, row.amendment_id) for row in ledger.write_rows(key)]


class TestOvertaken:
    @pytest.mark.asyncio
    async def test_a_task_link_amendment_is_one_record_carrying_only_the_sentence(
        self, harness, ledger,
    ):
        task, note = await _finished_task_note(harness, category=MemoryCategory.procedural_knowledge)
        judged = _task_judged(harness, note, task)
        calls: list[tuple[str, dict[str, Any]]] = []

        result = await _overtaken(harness, ledger, judged, caller=harness.recording_tool_caller(calls))

        assert result.outcome is WriteOutcome.WRITTEN, result
        [arguments] = _added(calls)
        assert arguments['category'] == 'procedural_knowledge'
        assert arguments['agent_id'] == AGENT_ID == 'overtaken-claims-adjudicator'
        payload = harness.payload(result.amendment_id)
        assert payload['data'] == SENTENCE
        assert payload['category'] == 'procedural_knowledge'
        assert payload['parent_id'] == note
        assert payload['kind'] == 'amendment'
        assert payload['x_contested'] is True
        assert payload['source'] == 'overtaken_claims'
        assert payload[CLAIM_KEY] == 'overtaken'
        assert payload[NOTE_KEY] == note
        assert payload['task_links'] == [harness.ref(task)]
        assert 'task_link_relations' not in payload
        assert _rows(ledger, judged.key) == [(WriteOutcome.WRITTEN, result.amendment_id)]

    @pytest.mark.asyncio
    async def test_a_child_notes_amendment_attaches_to_its_parent_in_the_parents_category(
        self, harness, ledger,
    ):
        parent = harness.seed_note(
            'The merge lane is the queue of verified branches.',
            created_at=T0 - timedelta(days=1), category=MemoryCategory.preferences_and_norms,
        )
        task, child = await _finished_task_note(harness, parent=parent)

        result = await _overtaken(harness, ledger, _task_judged(harness, child, task))

        assert result.outcome is WriteOutcome.WRITTEN, result
        payload = harness.payload(result.amendment_id)
        assert payload['parent_id'] == parent
        assert payload['category'] == 'preferences_and_norms'
        assert payload[NOTE_KEY] == child

    @pytest.mark.asyncio
    async def test_a_file_marker_amendment_declares_the_file(self, harness, ledger):
        note = harness.seed_note(FILE_TEXT, [{'kind': 'file', 'path': PATH}], created_at=T0)
        sha = harness.commit(PATH, 'v2 header\n', T0 + timedelta(days=1))

        result = await _overtaken(harness, ledger, _file_judged(harness, note, sha))

        assert result.outcome is WriteOutcome.WRITTEN, result
        payload = harness.payload(result.amendment_id)
        assert payload['data'] == FILE_SENTENCE
        assert payload['file_links'] == [PATH]
        assert 'task_links' not in payload
        assert payload[NOTE_KEY] == note


class TestStaleInput:
    async def _assert_stale(self, harness, ledger, judged: JudgedInput, field: str) -> None:
        result = await _overtaken(harness, ledger, judged)

        assert result.outcome is WriteOutcome.STALE_INPUT, result
        assert field in result.detail
        assert harness.mem0.added == []
        [row] = ledger.write_rows(judged.key)
        assert (row.outcome, row.amendment_id) == (WriteOutcome.STALE_INPUT, None)
        assert field in row.detail

    @pytest.mark.asyncio
    async def test_a_task_reopened_since_the_verdict(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        harness.reopen_task(task)

        await self._assert_stale(harness, ledger, _task_judged(harness, note, task), 'status')

    @pytest.mark.asyncio
    async def test_a_task_that_finished_another_way(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        harness.finish_task(task, how='found_on_main', commit=MERGE)

        await self._assert_stale(harness, ledger, _task_judged(harness, note, task), 'finished_how')

    @pytest.mark.asyncio
    async def test_a_note_rewritten_since_the_verdict(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        harness.rewrite_note(note, 'The merge lane is no longer parked.')

        await self._assert_stale(harness, ledger, _task_judged(harness, note, task), 'note')

    @pytest.mark.asyncio
    async def test_a_newer_commit_on_the_path(self, harness, ledger):
        note = harness.seed_note(FILE_TEXT, [{'kind': 'file', 'path': PATH}], created_at=T0)
        judged_sha = harness.commit(PATH, 'v2 header\n', T0 + timedelta(days=1))
        harness.commit(PATH, 'v3 header\n', T0 + timedelta(days=2))

        await self._assert_stale(harness, ledger, _file_judged(harness, note, judged_sha), 'newest_commit')


class TestCrashDedupe:
    @pytest.mark.asyncio
    async def test_an_unledgered_amendment_already_on_the_parent_is_adopted(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        judged = _task_judged(harness, note, task)
        existing = await ClaimsServer(harness.tool_caller()).add_amendment(PROJECT, AmendmentRequest(
            parent_id=note, text=SENTENCE, category=MemoryCategory.observations_and_summaries,
            agent_id=AGENT_ID, metadata={'x_contested': True, CLAIM_KEY: 'overtaken', NOTE_KEY: note},
            task_refs=(harness.ref(task),),
        ))
        calls: list[tuple[str, dict[str, Any]]] = []

        result = await _overtaken(harness, ledger, judged, caller=harness.recording_tool_caller(calls))

        assert result.outcome is WriteOutcome.ADOPTED, result
        assert result.amendment_id == existing.memory_id
        assert _added(calls) == []
        assert _rows(ledger, judged.key) == [(WriteOutcome.ADOPTED, existing.memory_id)]

    @pytest.mark.asyncio
    async def test_a_sibling_childs_amendment_on_the_same_task_is_not_adopted(self, harness, ledger):
        parent = harness.seed_note('The merge lane is the queue of verified branches.', created_at=T0)
        task, child = await _finished_task_note(harness, parent=parent)
        sibling = harness.seed_note(
            'Verify parks the lane too.', [{'id': int(task), 'relation': 'blocker'}],
            created_at=T0, parent=parent,
        )
        theirs = await _overtaken(harness, ledger, JudgedInput(
            key=ClaimKey(PROJECT, sibling, ClaimKind.TASK_LINK, harness.ref(task)),
            note_sha256=text_sha256('Verify parks the lane too.'),
            seen=JudgedTaskFacts(status='done', finished_how='merged'),
            sentence='The verify gate no longer parks the lane.',
        ))

        ours = await _overtaken(harness, ledger, _task_judged(harness, child, task))

        assert theirs.outcome is WriteOutcome.WRITTEN, theirs
        assert ours.outcome is WriteOutcome.WRITTEN, ours
        assert ours.amendment_id != theirs.amendment_id


class TestReopened:
    @pytest.mark.asyncio
    async def test_a_reopened_task_gets_one_fixed_amendment(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        judged = _task_judged(harness, note, task)
        overtaken = await _overtaken(harness, ledger, judged)
        harness.reopen_task(task)
        calls: list[tuple[str, dict[str, Any]]] = []
        caller = harness.recording_tool_caller(calls)

        reopened = await _reopened(harness, ledger, judged.key, caller=caller)
        again = await _reopened(harness, ledger, judged.key, caller=caller, at=NOW + timedelta(days=1))

        assert overtaken.outcome is WriteOutcome.WRITTEN, overtaken
        assert reopened is not None
        assert reopened.outcome is WriteOutcome.WRITTEN, reopened
        payload = harness.payload(reopened.amendment_id)
        assert payload['data'] == REOPENED_SENTENCE
        assert payload[CLAIM_KEY] == 'reopened'
        assert payload[NOTE_KEY] == note
        assert payload['parent_id'] == note
        assert payload['task_links'] == [harness.ref(task)]
        assert 'x_contested' not in payload
        assert again is None
        assert len(_added(calls)) == 1
        assert [row.claim for row in ledger.amendment_history(judged.key)] == [
            AmendmentClaim.OVERTAKEN, AmendmentClaim.REOPENED,
        ]

    @pytest.mark.asyncio
    async def test_a_task_finished_again_at_write_time_is_stale(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        judged = _task_judged(harness, note, task)
        await _overtaken(harness, ledger, judged)

        result = await _reopened(harness, ledger, judged.key)

        assert result is not None
        assert result.outcome is WriteOutcome.STALE_INPUT, result
        assert 'status' in result.detail
        assert [row.claim for row in ledger.amendment_history(judged.key)] == [AmendmentClaim.OVERTAKEN]

    @pytest.mark.asyncio
    async def test_a_claim_with_no_overtaken_amendment_has_nothing_to_reopen(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        harness.reopen_task(task)

        result = await _reopened(harness, ledger, _task_judged(harness, note, task).key)

        assert result is None
        assert harness.mem0.added == []

    @pytest.mark.asyncio
    async def test_a_task_finished_again_after_a_reopen_is_amended_afresh(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        judged = _task_judged(harness, note, task)
        first = await _overtaken(harness, ledger, judged)
        harness.reopen_task(task)
        await _reopened(harness, ledger, judged.key)
        harness.finish_task(task, how='merged', commit=MERGE)

        second = await _overtaken(harness, ledger, judged)

        assert second.outcome is WriteOutcome.WRITTEN, second
        assert second.amendment_id != first.amendment_id

    @pytest.mark.asyncio
    async def test_the_reopened_amendment_links_its_task_and_names_no_status(self, harness, ledger):
        task, note = await _finished_task_note(harness)
        judged = _task_judged(harness, note, task)
        await _overtaken(harness, ledger, judged)
        harness.reopen_task(task)
        calls: list[tuple[str, dict[str, Any]]] = []

        reopened = await _reopened(harness, ledger, judged.key, caller=harness.recording_tool_caller(calls))

        assert reopened is not None
        assert reopened.outcome is WriteOutcome.WRITTEN, reopened
        [arguments] = _added(calls)
        assert_writes_c5(
            as_service_write(arguments), project_id=PROJECT, subject=subject_task(PROJECT, task),
        )


class TestFailed:
    @pytest.mark.asyncio
    async def test_a_parent_outside_the_notes_categories(self, harness, ledger):
        task, note = await _finished_task_note(harness, category=MemoryCategory.entities_and_relations)
        judged = _task_judged(harness, note, task)

        result = await _overtaken(harness, ledger, judged)

        assert result.outcome is WriteOutcome.FAILED, result
        assert 'entities_and_relations' in result.detail
        assert harness.mem0.added == []
        assert _rows(ledger, judged.key) == [(WriteOutcome.FAILED, None)]

    @pytest.mark.asyncio
    async def test_a_refused_add_is_failed_and_never_retried_with_an_override(self, harness, ledger):
        task, note = await _finished_task_note(harness, category=MemoryCategory.procedural_knowledge)
        judged = _task_judged(harness, note, task)
        calls: list[tuple[str, dict[str, Any]]] = []
        inner = harness.recording_tool_caller(calls)

        async def refusing(tool: str, arguments: dict[str, Any]) -> dict[str, Any] | None:
            if tool == 'add_memory':
                calls.append((tool, dict(arguments)))
                return {
                    'error': 'an existing entry says the same',
                    'error_type': 'ProceduralKnowledgeNearDuplicateWriteRejected',
                }
            return await inner(tool, arguments)

        result = await _overtaken(harness, ledger, judged, caller=refusing)

        assert result.outcome is WriteOutcome.FAILED, result
        assert 'ProceduralKnowledgeNearDuplicateWriteRejected' in result.detail
        [arguments] = _added(calls)
        assert 'allow_near_duplicate' not in arguments['metadata']
        [row] = ledger.write_rows(judged.key)
        assert row.outcome is WriteOutcome.FAILED
        assert 'ProceduralKnowledgeNearDuplicateWriteRejected' in row.detail
