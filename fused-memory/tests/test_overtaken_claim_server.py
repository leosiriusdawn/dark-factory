"""The overtaken-claim adjudicator's port onto the running server (PRD fused-recall-relations-and-routes C7).

C7 reads note text, task facts, landed-task titles and existing amendments
through the server's tools, and writes only through ``add_memory``, so the
server's journal and authorisation apply. Every test here drives
``ClaimsServer`` through the in-process tool caller of a real server over a
real task store (``_overtaken_claims_harness.py``), except the error-reply
tests, whose transport answers every call with an error.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio
from _code_writer_links import assert_writes_c5, subject_task
from _overtaken_claims_harness import PROJECT, as_service_write, overtaken_claims_harness

from fused_memory.maintenance.link_heal_store import StoreReadFailed
from fused_memory.maintenance.overtaken_claim_server import (
    AmendmentReply,
    AmendmentRequest,
    ClaimsServer,
    TaskFactsView,
    TaskLookup,
)
from fused_memory.models.enums import MemoryCategory

pytestmark = pytest.mark.medium

T0 = datetime(2026, 11, 1, 12, tzinfo=UTC)
AGENT = 'overtaken-claims-adjudicator'
SENTENCE = 'The fix this note waited on has landed.'


@pytest_asyncio.fixture
async def harness(tmp_path, mock_config, build_memory_service):
    async with overtaken_claims_harness(tmp_path, mock_config, build_memory_service) as built:
        yield built


def _request(parent_id: str, **overrides: Any) -> AmendmentRequest:
    fields: dict[str, Any] = {
        'parent_id': parent_id,
        'text': SENTENCE,
        'category': MemoryCategory.observations_and_summaries,
        'agent_id': AGENT,
        'metadata': {'x_contested': True},
    }
    fields.update(overrides)
    return AmendmentRequest(**fields)


class TestReadNote:
    @pytest.mark.asyncio
    async def test_a_note_reads_back_with_its_text_and_declaration(self, harness):
        note = harness.seed_note(
            'the merge lane waits on task 7', [{'id': 7, 'relation': 'blocker'}], created_at=T0,
        )

        record = await ClaimsServer(harness.tool_caller()).read_note(PROJECT, note)

        assert record is not None
        assert record.text == 'the merge lane waits on task 7'
        assert record.metadata['task_links'] == [harness.ref(7)]
        assert record.metadata['task_link_relations'] == {harness.ref(7): 'blocker'}

    @pytest.mark.asyncio
    async def test_an_unknown_id_reads_as_none(self, harness):
        unknown = '33333333-3333-4333-8333-333333333333'

        assert await ClaimsServer(harness.tool_caller()).read_note(PROJECT, unknown) is None


class TestTaskFacts:
    @pytest.mark.asyncio
    async def test_a_done_a_pending_and_a_missing_task(self, harness):
        done = await harness.add_task('ship the parser')
        pending = await harness.add_task('the follow-up')
        harness.finish_task(done, how='merged', commit='b' * 40)
        missing = harness.ref(9999)

        facts = await ClaimsServer(harness.tool_caller()).task_facts(
            [harness.ref(done), harness.ref(pending), missing], PROJECT,
        )

        assert facts[harness.ref(done)] == TaskFactsView(
            lookup=TaskLookup.FOUND, status='done', title='ship the parser', finished_how='merged',
        )
        assert facts[harness.ref(pending)] == TaskFactsView(
            lookup=TaskLookup.FOUND, status='pending', title='the follow-up', finished_how=None,
        )
        assert facts[missing].lookup is TaskLookup.NO_SUCH_TASK
        assert facts[missing].status is None

    @pytest.mark.asyncio
    async def test_150_refs_are_asked_in_two_calls_of_at_most_100(self, harness):
        calls: list[tuple[str, dict[str, Any]]] = []
        refs = [harness.ref(number) for number in range(1, 151)]

        facts = await ClaimsServer(harness.recording_tool_caller(calls)).task_facts(refs, PROJECT)

        sizes = [len(arguments['refs']) for tool, arguments in calls if tool == 'get_task_facts']
        assert len(sizes) == 2
        assert max(sizes) <= 100
        assert sum(sizes) == 150
        assert set(facts) == set(refs)
        assert {view.lookup for view in facts.values()} == {TaskLookup.NO_SUCH_TASK}


class TestLandedTaskTitles:
    @pytest.mark.asyncio
    async def test_the_title_of_a_task_whose_landing_touched_the_path(self, harness):
        landed = await harness.add_task('rework the verify gate')
        other = await harness.add_task('an unrelated change')
        harness.finish_task(landed, commit='c' * 40)
        harness.finish_task(other, commit='d' * 40)
        await harness.record_landing(
            landed, commit='c' * 40, landed_at=T0 + timedelta(days=1), paths=['src/verify.py'],
        )
        await harness.record_landing(
            other, commit='d' * 40, landed_at=T0 + timedelta(days=1), paths=['src/other.py'],
        )
        server = ClaimsServer(harness.tool_caller())

        titles = await server.landed_task_titles(harness.root, 'src/verify.py', since=T0)
        later = await server.landed_task_titles(
            harness.root, 'src/verify.py', since=T0 + timedelta(days=2),
        )

        assert titles == ('rework the verify gate',)
        assert later == ()


class TestAddAmendment:
    @pytest.mark.asyncio
    async def test_a_task_amendment_lands_attached_and_declares_the_task_without_a_relation(
        self, harness,
    ):
        task = await harness.add_task('fix the lane')
        note = harness.seed_note(
            'the lane stays stuck until its fix lands',
            [{'id': int(task), 'relation': 'fix'}],
            created_at=T0,
        )
        calls: list[tuple[str, dict[str, Any]]] = []
        server = ClaimsServer(harness.recording_tool_caller(calls))

        reply = await server.add_amendment(PROJECT, _request(note, task_refs=(harness.ref(task),)))

        assert reply.landed, reply
        assert [tool for tool, _ in calls] == ['add_memory']
        [(_, arguments)] = calls
        assert arguments['category'] == 'observations_and_summaries'
        assert arguments['agent_id'] == AGENT
        assert arguments['entities'] == [{'kind': 'task', 'id': str(task), 'project_id': PROJECT}]
        payload = harness.payload(reply.memory_id)
        assert payload['data'] == SENTENCE
        assert payload['parent_id'] == note
        assert payload['kind'] == 'amendment'
        assert payload['source'] == 'overtaken_claims'
        assert payload['category'] == 'observations_and_summaries'
        assert payload['x_contested'] is True
        assert payload['task_links'] == [harness.ref(task)]
        assert 'task_link_relations' not in payload

    @pytest.mark.asyncio
    async def test_a_file_amendment_declares_the_file(self, harness):
        note = harness.seed_note(
            'src/a.py parses the header', [{'kind': 'file', 'path': 'src/a.py'}], created_at=T0,
        )

        reply = await ClaimsServer(harness.tool_caller()).add_amendment(
            PROJECT, _request(note, file_paths=('src/a.py',)),
        )

        assert reply.landed, reply
        payload = harness.payload(reply.memory_id)
        assert payload['file_links'] == ['src/a.py']
        assert 'task_links' not in payload

    @pytest.mark.asyncio
    async def test_the_parents_amendments_are_listed(self, harness):
        note = harness.seed_note(
            'src/a.py parses the header', [{'kind': 'file', 'path': 'src/a.py'}], created_at=T0,
        )
        unrelated = harness.seed_note('another note', created_at=T0)
        server = ClaimsServer(harness.tool_caller())
        reply = await server.add_amendment(PROJECT, _request(note, file_paths=('src/a.py',)))
        await server.add_amendment(PROJECT, _request(unrelated, file_paths=('src/b.py',)))

        listed = await server.amendments_of(PROJECT, note)

        assert [amendment.memory_id for amendment in listed] == [reply.memory_id]
        assert listed[0].metadata['file_links'] == ['src/a.py']

    @pytest.mark.asyncio
    async def test_a_server_refusal_is_a_write_that_did_not_land(self, harness):
        note = harness.seed_note('a note', created_at=T0)

        reply = await ClaimsServer(harness.tool_caller()).add_amendment(
            'not_a_registered_project', _request(note, file_paths=('src/a.py',)),
        )

        assert not reply.landed
        assert reply.memory_id is None
        assert reply.error_type == 'ValidationError'
        assert 'not_a_registered_project' in (reply.error or '')


class TestAmendmentsLinkTheirTask:
    """C5 of plans/live-task-facts-at-recall-prd.md, read off the port's one ``add_memory`` call."""

    @pytest.mark.asyncio
    async def test_a_task_amendment_links_exactly_its_task(self, harness):
        task = await harness.add_task('fix the lane')
        note = harness.seed_note(
            'the lane stays stuck until its fix lands',
            [{'id': int(task), 'relation': 'fix'}],
            created_at=T0,
        )

        calls: list[tuple[str, dict[str, Any]]] = []

        reply = await ClaimsServer(harness.recording_tool_caller(calls)).add_amendment(
            PROJECT, _request(note, task_refs=(harness.ref(task),)),
        )

        assert reply.landed, reply
        [(_, arguments)] = calls
        assert_writes_c5(
            as_service_write(arguments), project_id=PROJECT, subject=subject_task(PROJECT, task),
        )

    @pytest.mark.asyncio
    async def test_a_file_amendment_links_no_task(self, harness):
        note = harness.seed_note(
            'src/a.py parses the header', [{'kind': 'file', 'path': 'src/a.py'}], created_at=T0,
        )

        calls: list[tuple[str, dict[str, Any]]] = []

        reply = await ClaimsServer(harness.recording_tool_caller(calls)).add_amendment(
            PROJECT, _request(note, file_paths=('src/a.py',)),
        )

        assert reply.landed, reply
        [(_, arguments)] = calls
        assert_writes_c5(as_service_write(arguments), project_id=PROJECT, subject=None)


class TestAmendmentRequest:
    def test_empty_text_is_refused(self):
        with pytest.raises(ValueError, match='text'):
            _request('p', text='  ', file_paths=('src/a.py',))

    def test_a_graph_category_is_refused_by_name(self):
        with pytest.raises(ValueError, match='entities_and_relations'):
            _request('p', category=MemoryCategory.entities_and_relations, file_paths=('src/a.py',))

    @pytest.mark.parametrize('key', ['parent_id', 'kind', 'source'])
    def test_metadata_cannot_carry_a_key_the_port_stamps(self, key):
        with pytest.raises(ValueError, match=key):
            _request('p', metadata={key: 'x'}, file_paths=('src/a.py',))


def _refusing_caller(error_type: str = 'StoreDown'):
    async def call(tool: str, arguments: dict[str, Any]) -> dict[str, Any] | None:
        return {'error': 'the store is down', 'error_type': error_type}

    return call


_READS = {
    'read_note': lambda server: server.read_note(PROJECT, 'n'),
    'task_facts': lambda server: server.task_facts([f'{PROJECT}:1'], PROJECT),
    'landed_task_titles': lambda server: server.landed_task_titles('/repo', 'src/a.py', since=T0),
    'amendments_of': lambda server: server.amendments_of(PROJECT, 'p'),
}


class TestErrorReplies:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('read', list(_READS))
    async def test_a_read_answered_with_an_error_raises_naming_it(self, read):
        with pytest.raises(StoreReadFailed) as caught:
            await _READS[read](ClaimsServer(_refusing_caller()))

        assert caught.value.error_type == 'StoreDown'
        assert 'StoreDown' in str(caught.value)

    @pytest.mark.asyncio
    async def test_a_write_answered_with_an_error_did_not_land(self):
        reply = await ClaimsServer(_refusing_caller()).add_amendment(
            PROJECT, _request('p', file_paths=('src/a.py',)),
        )

        assert reply == AmendmentReply(
            landed=False, memory_id=None, error_type='StoreDown', error='the store is down',
        )
