"""``task_facts_field``: the C3 ``task_facts`` reply field (plans/live-task-facts-at-recall-prd.md) over a real store."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from _task_facts_store import TaskFactsStore
from orchestrator.completion_record import completion_record_metadata

from fused_memory.backends.task_backend_types import TaskFactsRow
from fused_memory.middleware.recall_annotation import MAX_RESULTS_SCANNED
from fused_memory.middleware.task_facts import NO_TASK_STORE, TaskFactsReader, TaskRef
from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import MemoryResult
from fused_memory.server.task_facts_reply import (
    MAX_TASK_FACTS_REFS,
    parse_task_fact_refs,
    task_facts_by_ref,
    task_facts_field,
    written_task_facts,
)
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import DeclaredLink, Relation
from fused_memory.utils.relation_reading import Reading
from server.task_facts_harness import NO_STORE, task_facts_store_fixture, without_read_at

pytestmark = [pytest.mark.whole_tree_guard]

PROJECT = 'dark_factory'

store = task_facts_store_fixture(PROJECT)


async def _field(
    store: TaskFactsStore, results: Sequence[MemoryResult], reader: TaskFactsReader | None,
) -> dict[str, Any]:
    counted = await task_facts_field(
        results, project_id=PROJECT, reader=reader, known_projects=store.known_projects,
    )
    return counted.field


def _bare_link(result_id: str, binding: str) -> dict[str, Any]:
    return {'result_id': result_id, 'binding': binding, 'relation': None, 'reading': None}


class RaisingReader:
    async def get_task_facts(self, ids: Sequence[str], project_root: str) -> Mapping[str, TaskFactsRow]:
        raise RuntimeError('store is down')


def _note(id: str, content: str) -> MemoryResult:
    return MemoryResult(id=id, content=content, source_store=SourceStore.mem0)


def _edge(id: str, fact: str, entities: list[str]) -> MemoryResult:
    return MemoryResult(id=id, content=fact, source_store=SourceStore.graphiti, entities=entities)


@pytest.mark.asyncio
async def test_structural_and_mentioned_tasks_carry_their_live_facts(store: TaskFactsStore):
    done = await store.add('Ship the fix')
    pending = await store.add('Wire the reply')
    blocker = await store.add('Land the store read')
    await store.backend.add_dependency(pending, blocker, store.root)
    store.merge(done, 'abc123def')

    reply = await _field(store, [
        _note('m1', f'Task {done} remains pending'),
        _edge('g1', 'Leo reviewed the wiring', [f'Task {pending}']),
    ], store.backend)

    read_at = datetime.fromisoformat(reply.pop('read_at'))
    assert read_at.tzinfo is not None and read_at.utcoffset() is not None
    assert reply == {
        'tasks': [
            {
                'ref': f'{PROJECT}:{pending}', 'binding': 'structural', 'result_ids': ['g1'],
                'links': [_bare_link('g1', 'structural')],
                'lookup': 'found', 'status': 'pending', 'title': 'Wire the reply',
                'waits_on': [{'ref': f'{PROJECT}:{blocker}', 'status': 'pending'}], 'finished': None,
            },
            {
                'ref': f'{PROJECT}:{done}', 'binding': 'mentioned', 'result_ids': ['m1'],
                'links': [_bare_link('m1', 'mentioned')],
                'lookup': 'found', 'status': 'done', 'title': 'Ship the fix',
                'waits_on': [], 'finished': {'how': 'merged', 'commit': 'abc123def'},
            },
        ],
        'ambiguous': [],
        'omitted_tasks': 0,
        'results_not_scanned': 0,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize('content', ['Task 12 remains pending', 'Nothing about work items'])
async def test_no_reader_is_unavailable_whatever_the_results_say(store: TaskFactsStore, content: str):
    reply = await _field(store, [_note('m1', content)], None)

    assert reply == NO_STORE


@pytest.mark.asyncio
async def test_results_naming_no_task_give_an_empty_task_list(store: TaskFactsStore):
    reply = await _field(store, [_note('m1', 'Leo prefers small commits')], store.backend)

    assert 'read_at' in reply
    assert {key: value for key, value in reply.items() if key != 'read_at'} == {
        'tasks': [], 'ambiguous': [], 'omitted_tasks': 0, 'results_not_scanned': 0,
    }


@pytest.mark.asyncio
async def test_an_id_the_store_lacks_is_no_such_task_with_no_facts(store: TaskFactsStore):
    reply = await _field(store, [_note('m1', 'Task 4242 was filed')], store.backend)

    assert reply['tasks'] == [
        {
            'ref': f'{PROJECT}:4242', 'binding': 'mentioned', 'result_ids': ['m1'],
            'links': [_bare_link('m1', 'mentioned')], 'lookup': 'no_such_task',
        },
    ]


@pytest.mark.asyncio
async def test_a_failed_store_read_is_could_not_check_with_its_reason(store: TaskFactsStore):
    reply = await _field(store, [_note('m1', 'Task 77 was filed')], RaisingReader())

    [entry] = reply['tasks']
    assert {key: entry[key] for key in ('ref', 'binding', 'result_ids', 'lookup')} == {
        'ref': f'{PROJECT}:77', 'binding': 'mentioned', 'result_ids': ['m1'], 'lookup': 'could_not_check',
    }
    assert 'RuntimeError' in entry['reason']
    assert not {'status', 'title', 'waits_on', 'finished'} & entry.keys()


@pytest.mark.asyncio
async def test_results_past_the_scan_bound_are_counted(store: TaskFactsStore):
    results = [_note(f'm{i}', 'Leo prefers small commits') for i in range(MAX_RESULTS_SCANNED + 1)]

    reply = await _field(store, results, store.backend)

    assert reply['results_not_scanned'] == 1


@pytest.mark.asyncio
async def test_a_fault_inside_the_join_is_reported_not_raised(store: TaskFactsStore):
    contentless = MemoryResult.model_construct(id='m1', source_store=SourceStore.mem0)

    reply = await _field(store, [contentless], store.backend)

    assert list(reply) == ['unavailable']
    assert reply['unavailable'].startswith('task facts join failed: ')



async def _written(
    store: TaskFactsStore,
    content: str,
    *,
    written_ids: Sequence[str] = ('m1',),
    declared: Any = None,
    metadata: dict[str, Any] | None = None,
    reader: TaskFactsReader | None,
) -> dict[str, Any] | None:
    return await written_task_facts(
        content, written_ids=list(written_ids), declared=declared,
        metadata=metadata, project_id=PROJECT, reader=reader, known_projects=store.known_projects,
    )


class TestWrittenTaskFacts:
    """``written_task_facts``: the C3 field a write tool's reply echoes for the text it stored."""

    @pytest.mark.asyncio
    async def test_a_declared_task_is_structural_and_a_named_one_mentioned(self, store: TaskFactsStore):
        declared_task = await store.add('Wire the reply')
        named = await store.add('Ship the fix')
        store.merge(named, 'abc123def')

        reply = await _written(
            store, f'Leo saw task {named} still pending while reviewing the wiring',
            written_ids=('m1', 'm2'), declared=[{'kind': 'task', 'id': declared_task}],
            reader=store.backend,
        )

        assert without_read_at(reply) == {
            'tasks': [
                {
                    'ref': f'{PROJECT}:{declared_task}', 'binding': 'structural', 'result_ids': ['m1', 'm2'],
                    'links': [_bare_link('m1', 'structural'), _bare_link('m2', 'structural')],
                    'lookup': 'found', 'status': 'pending', 'title': 'Wire the reply',
                    'waits_on': [], 'finished': None,
                },
                {
                    'ref': f'{PROJECT}:{named}', 'binding': 'mentioned', 'result_ids': ['m1', 'm2'],
                    'links': [_bare_link('m1', 'mentioned'), _bare_link('m2', 'mentioned')],
                    'lookup': 'found', 'status': 'done', 'title': 'Ship the fix',
                    'waits_on': [], 'finished': {'how': 'merged', 'commit': 'abc123def'},
                },
            ],
            'ambiguous': [],
            'omitted_tasks': 0,
            'results_not_scanned': 0,
        }

    @pytest.mark.asyncio
    async def test_a_declared_task_of_an_unregistered_project_could_not_be_checked(self, store: TaskFactsStore):
        reply = await _written(
            store, 'Mirrors the upstream fix',
            declared=[{'kind': 'task', 'id': 132, 'project_id': 'reify'}], reader=store.backend,
        )

        assert without_read_at(reply)['tasks'] == [
            {
                'ref': 'reify:132', 'binding': 'structural', 'result_ids': ['m1'],
                'links': [_bare_link('m1', 'structural')], 'lookup': 'could_not_check', 'reason': 'project not registered',
            },
        ]

    @pytest.mark.asyncio
    async def test_a_completion_record_is_structural_though_the_text_never_names_it(self, store: TaskFactsStore):
        recorded = await store.add('Ship the fix')

        reply = await _written(
            store, 'Merged the fix.', metadata=completion_record_metadata(recorded), reader=store.backend,
        )

        [entry] = without_read_at(reply)['tasks']
        assert (entry['ref'], entry['binding'], entry['lookup']) == (f'{PROJECT}:{recorded}', 'structural', 'found')

    @pytest.mark.asyncio
    async def test_text_naming_no_task_gives_no_field(self, store: TaskFactsStore):
        assert await _written(store, 'Leo prefers small commits', reader=store.backend) is None

    @pytest.mark.asyncio
    async def test_no_reader_is_unavailable_even_for_text_naming_no_task(self, store: TaskFactsStore):
        reply = await _written(store, 'Leo prefers small commits', reader=None)

        assert reply == NO_STORE

    @pytest.mark.asyncio
    async def test_an_ambiguous_number_alone_still_gives_the_field(self, store: TaskFactsStore):
        reply = await _written(store, 'reify:3674 blocks task 3674', reader=store.backend)

        field = without_read_at(reply)
        assert (field['tasks'], field['ambiguous']) == ([], ['3674'])

    @pytest.mark.asyncio
    async def test_a_write_with_no_id_binds_to_the_empty_id(self, store: TaskFactsStore):
        named = await store.add('Ship the fix')

        reply = await _written(store, f'Task {named} still waits', written_ids=(), reader=store.backend)

        [entry] = without_read_at(reply)['tasks']
        assert entry['result_ids'] == ['']

    @pytest.mark.asyncio
    async def test_a_malformed_declaration_is_reported_not_raised(self, store: TaskFactsStore):
        reply = await _written(store, 'Task 12 still waits', declared='Task 12', reader=store.backend)

        assert reply is not None and list(reply) == ['unavailable']
        assert reply['unavailable'].startswith('task facts join failed: ')


def _declaring(id: str, task_id: str, relation: Relation | None, *, project_id: str = '') -> MemoryResult:
    link = DeclaredLink(Referent(number=str(task_id), project_id=project_id), relation)
    return MemoryResult(id=id, content='Nothing named.', source_store=SourceStore.mem0, declared_links=(link,))


def _links(reply: Mapping[str, Any], ref: str) -> list[dict[str, Any]]:
    [entry] = [entry for entry in reply['tasks'] if entry['ref'] == ref]
    return entry['links']


class TestDeclaredLinksInTheReply:
    """Each entry's links carry the declared relation and its live reading (relations PRD C3)."""

    @pytest.mark.asyncio
    async def test_b9_a_declared_fix_reads_from_the_live_status(self, store: TaskFactsStore):
        task = await store.add('Ship the fix')
        results = [_declaring('m1', task, Relation.FIX)]

        before = await _field(store, results, store.backend)
        store.merge(task, 'abc123def')
        after = await _field(store, results, store.backend)

        link = {'result_id': 'm1', 'binding': 'structural', 'relation': 'fix'}
        assert _links(before, f'{PROJECT}:{task}') == [{**link, 'reading': 'fix not landed'}]
        assert _links(after, f'{PROJECT}:{task}') == [{**link, 'reading': 'fix landed'}]

    @pytest.mark.asyncio
    async def test_b10_a_blocker_on_a_cancelled_task_is_withdrawn(self, store: TaskFactsStore):
        task = await store.add('Hold the lane', status='cancelled')

        reply = await _field(store, [_declaring('m1', task, Relation.BLOCKER)], store.backend)

        assert _links(reply, f'{PROJECT}:{task}') == [
            {'result_id': 'm1', 'binding': 'structural', 'relation': 'blocker', 'reading': 'blocker withdrawn'},
        ]

    @pytest.mark.asyncio
    async def test_the_reading_counts_are_the_readings_the_field_shows(self, store: TaskFactsStore):
        open_fix = await store.add('Ship the fix')
        cleared = await store.add('Hold the lane', status='cancelled')
        results = [
            _declaring('m1', open_fix, Relation.FIX), _declaring('m2', open_fix, Relation.FIX),
            _declaring('m3', cleared, Relation.BLOCKER), _declaring('m4', cleared, Relation.CAUSE),
        ]

        counted = await task_facts_field(
            results, project_id=PROJECT, reader=store.backend, known_projects=store.known_projects,
        )

        assert counted.readings == Counter({Reading.FIX_NOT_LANDED: 2, Reading.BLOCKER_WITHDRAWN: 1})
        shown = [link['reading'] for entry in counted.field['tasks'] for link in entry['links'] if link['reading']]
        assert Counter(shown) == counted.readings

    @pytest.mark.asyncio
    @pytest.mark.parametrize('case', ['no-reader', 'join-failed'])
    async def test_an_unavailable_field_counts_no_readings(self, store: TaskFactsStore, case: str):
        task = await store.add('Ship the fix')
        declaring = _declaring('m1', task, Relation.FIX)
        contentless = MemoryResult.model_construct(id='m2', source_store=SourceStore.mem0)
        results, reader = ([declaring], None) if case == 'no-reader' else ([declaring, contentless], store.backend)

        counted = await task_facts_field(
            results, project_id=PROJECT, reader=reader, known_projects=store.known_projects,
        )

        assert list(counted.field) == ['unavailable']
        assert counted.readings == Counter()

    @pytest.mark.asyncio
    async def test_a_mentioned_result_has_no_relation_and_no_reading(self, store: TaskFactsStore):
        task = await store.add('Ship the fix')

        reply = await _field(store, [_note('m1', f'Task {task} is pending')], store.backend)

        assert _links(reply, f'{PROJECT}:{task}') == [
            {'result_id': 'm1', 'binding': 'mentioned', 'relation': None, 'reading': None},
        ]

    @pytest.mark.asyncio
    async def test_a_declared_link_to_an_unregistered_project_has_no_reading(self, store: TaskFactsStore):
        reply = await _field(store, [_declaring('m1', '132', Relation.FIX, project_id='reify')], store.backend)

        [entry] = reply['tasks']
        assert entry['lookup'] == 'could_not_check'
        assert entry['links'] == [
            {'result_id': 'm1', 'binding': 'structural', 'relation': 'fix', 'reading': None},
        ]

    @pytest.mark.asyncio
    async def test_an_unreadable_registry_is_named_at_the_top_level(self, store: TaskFactsStore):
        reason = 'declared link registry could not be read: OperationalError: database is locked'

        with_reason = await task_facts_field(
            [], project_id=PROJECT, reader=store.backend, known_projects=store.known_projects,
            declared_links_unavailable=reason,
        )
        without = await _field(store, [], store.backend)

        assert with_reason.field['declared_links_unavailable'] == reason
        assert 'declared_links_unavailable' not in without

    @pytest.mark.asyncio
    async def test_the_write_echo_carries_the_links_just_declared(self, store: TaskFactsStore):
        task = await store.add('Ship the fix')

        reply = await _written(
            store, 'Nothing named.', written_ids=('m9',),
            declared=[{'id': int(task), 'relation': 'fix'}, {'kind': 'file', 'path': 'a/b.py'}],
            reader=store.backend,
        )

        [entry] = without_read_at(reply)['tasks']
        assert entry['binding'] == 'structural'
        assert entry['links'] == [
            {'result_id': 'm9', 'binding': 'structural', 'relation': 'fix', 'reading': 'fix not landed'},
        ]


_FIXTURE = Path(__file__).resolve().parents[3] / 'shared' / 'tests' / 'fixtures' / 'task_facts' / 'c3_field.json'


def _key_sets_by_lookup(entries: Sequence[Mapping[str, Any]]) -> dict[str, set[frozenset[str]]]:
    by_lookup: dict[str, set[frozenset[str]]] = {}
    for entry in entries:
        by_lookup.setdefault(entry['lookup'], set()).add(frozenset(entry))
    return by_lookup


def _nested_key_sets(entries: Sequence[Mapping[str, Any]], key: str) -> set[frozenset[str]]:
    nested: set[frozenset[str]] = set()
    for entry in entries:
        value = entry.get(key)
        items = value if isinstance(value, list) else [value] if isinstance(value, dict) else []
        nested.update(frozenset(item) for item in items)
    return nested


class TestFixtureMatchesTheProducer:
    """shared/tests/fixtures/task_facts/c3_field.json carries exactly the keys this serialiser emits,
    so a key rename here cannot leave the fixture, and the orchestrator parser it feeds, stale."""

    @pytest.mark.asyncio
    async def test_the_fixture_has_the_producers_keys_for_every_lookup_kind(self, store: TaskFactsStore):
        merged = await store.add('Ship the fix')
        waiting = await store.add('Wire the reply')
        blocker = await store.add('Land the store read')
        await store.backend.add_dependency(waiting, blocker, store.root)
        store.merge(merged, 'abc123def')

        reply = await _field(store, [
            _edge('g1', 'Leo merged the fix', [f'Task {merged}']),
            _edge('g2', 'Leo reviewed the wiring', [f'Task {waiting}']),
            _edge('g3', 'mirrors a task', ['reify:132']),
            _note('m1', 'Task 4242 was filed'),
        ], store.backend)
        fixture = json.loads(_FIXTURE.read_text())['task_facts']

        produced = _key_sets_by_lookup(reply['tasks'])
        assert set(produced) == {'found', 'no_such_task', 'could_not_check'}
        assert set(fixture) == set(reply)
        assert _key_sets_by_lookup(fixture['tasks']) == produced
        assert _nested_key_sets(fixture['tasks'], 'waits_on') == _nested_key_sets(reply['tasks'], 'waits_on')
        assert _nested_key_sets(fixture['tasks'], 'finished') == _nested_key_sets(reply['tasks'], 'finished')
        assert _nested_key_sets(fixture['tasks'], 'links') == _nested_key_sets(reply['tasks'], 'links')


class TestParseTaskFactRefs:
    def test_refs_keep_first_appearance_order_and_collapse_duplicates(self):
        refs = parse_task_fact_refs(['5', 'reify:3', f'{PROJECT}:5', '9'], default_project_id=PROJECT)

        assert refs == (TaskRef(PROJECT, '5'), TaskRef('reify', '3'), TaskRef(PROJECT, '9'))

    def test_exactly_the_bound_of_distinct_refs_is_accepted(self):
        texts = [str(n) for n in range(1, MAX_TASK_FACTS_REFS + 1)]

        assert len(parse_task_fact_refs(texts, default_project_id=PROJECT)) == MAX_TASK_FACTS_REFS

    def test_one_more_than_the_bound_is_refused(self):
        texts = [str(n) for n in range(1, MAX_TASK_FACTS_REFS + 2)]

        with pytest.raises(ValueError, match=str(MAX_TASK_FACTS_REFS)):
            parse_task_fact_refs(texts, default_project_id=PROJECT)

    def test_duplicates_do_not_count_against_the_bound(self):
        texts = [str(n) for n in range(1, MAX_TASK_FACTS_REFS + 1)] + ['1', f'{PROJECT}:2']

        assert len(parse_task_fact_refs(texts, default_project_id=PROJECT)) == MAX_TASK_FACTS_REFS

    def test_an_int_is_a_bare_id_and_collapses_with_its_text(self):
        refs = parse_task_fact_refs([7, '7', f'{PROJECT}:7', 8], default_project_id=PROJECT)

        assert refs == (TaskRef(PROJECT, '7'), TaskRef(PROJECT, '8'))

    def test_a_non_positive_int_is_malformed(self):
        with pytest.raises(ValueError) as refused:
            parse_task_fact_refs([0, -3], default_project_id=PROJECT)

        assert "'0'" in str(refused.value) and "'-3'" in str(refused.value)

    def test_every_malformed_text_is_named(self):
        with pytest.raises(ValueError) as refused:
            parse_task_fact_refs(['15.2', '7', 'abc', 'reify:0'], default_project_id=PROJECT)

        for text in ('15.2', 'abc', 'reify:0'):
            assert repr(text) in str(refused.value)


class TestTaskFactsByRef:
    async def _by_ref(self, store: TaskFactsStore, refs: Sequence[TaskRef], reader: TaskFactsReader | None):
        return without_read_at(await task_facts_by_ref(
            refs, reader=reader, known_projects=store.known_projects,
        ))

    @pytest.mark.asyncio
    async def test_every_ref_has_one_entry_in_request_order(self, store: TaskFactsStore):
        done = await store.add('Ship the fix')
        store.merge(done, 'abc123def')

        reply = await self._by_ref(
            store, [TaskRef(PROJECT, '4242'), TaskRef('nowhere', '3'), TaskRef(PROJECT, done)], store.backend,
        )

        assert reply == {'tasks': [
            {'ref': f'{PROJECT}:4242', 'lookup': 'no_such_task'},
            {'ref': 'nowhere:3', 'lookup': 'could_not_check', 'reason': 'project not registered'},
            {
                'ref': f'{PROJECT}:{done}', 'lookup': 'found', 'status': 'done', 'title': 'Ship the fix',
                'waits_on': [], 'finished': {'how': 'merged', 'commit': 'abc123def'},
            },
        ]}

    @pytest.mark.asyncio
    async def test_no_reader_is_could_not_check_for_every_ref(self, store: TaskFactsStore):
        reply = await self._by_ref(store, [TaskRef(PROJECT, '1'), TaskRef(PROJECT, '2')], None)

        assert reply == {'tasks': [
            {'ref': f'{PROJECT}:1', 'lookup': 'could_not_check', 'reason': NO_TASK_STORE},
            {'ref': f'{PROJECT}:2', 'lookup': 'could_not_check', 'reason': NO_TASK_STORE},
        ]}

    @pytest.mark.asyncio
    async def test_no_refs_give_an_empty_task_list(self, store: TaskFactsStore):
        assert await self._by_ref(store, [], store.backend) == {'tasks': []}

    @pytest.mark.asyncio
    async def test_an_entry_is_the_reply_fields_entry_less_its_binding(self, store: TaskFactsStore):
        pending = await store.add('Wire the reply')
        blocker = await store.add('Land the store read')
        await store.backend.add_dependency(pending, blocker, store.root)
        done = await store.add('Ship the fix')
        store.merge(done, 'abc123def')

        field = await _field(store, [
            _edge('g1', 'Leo reviewed the wiring', [f'Task {pending}', f'Task {done}']),
        ], store.backend)
        by_ref = await self._by_ref(
            store, [TaskRef(PROJECT, pending), TaskRef(PROJECT, done)], store.backend,
        )

        field_entries = {
            entry['ref']: {key: value for key, value in entry.items() if key not in ('binding', 'result_ids', 'links')}
            for entry in field['tasks']
        }
        assert {entry['ref']: entry for entry in by_ref['tasks']} == field_entries
        assert len(field_entries) == 2
