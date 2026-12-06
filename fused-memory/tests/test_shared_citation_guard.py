"""Tests for the memory-level shared-citation guard (task 5151, esc-3796-1 (e))."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from fused_memory.reconciliation.journal import ReconciliationJournal
from fused_memory.reconciliation.shared_citation_guard import (
    FindingCiter,
    UnreadableFindingCitation,
    collect_finding_citers,
    collect_finding_citers_many,
    scan_finding_citations,
    scan_finding_citations_many,
    split_motivating_citers,
)

MEMORY_ID = '0537dbec-f74a-4430-bd39-9e719a361ac8'
OTHER_ID = '11111111-2222-3333-4444-555555555555'
THIRD_ID = '66666666-7777-4888-9999-000000000000'

CITER_KEYS = {
    'run_id',
    'project_id',
    'run_status',
    'stage',
    'finding_id',
    'flag_type',
    'suggested_action',
}


def _citation(memory_id: str = MEMORY_ID, store: str = 'mem0') -> dict:
    return {'memory_id': memory_id, 'store': store}


def _finding(
    finding_id: str | None = 'f-1',
    *,
    cited: list | None = None,
    flag_type: str = 'stale_memory',
    description: str = 'a finding',
    suggested_action: str = 'review it',
    **extra,
) -> dict:
    finding: dict = {
        'flag_type': flag_type,
        'description': description,
        'suggested_action': suggested_action,
        'cited_memories': [_citation()] if cited is None else cited,
        **extra,
    }
    if finding_id is not None:
        finding['finding_id'] = finding_id
    return finding


def _row(
    run_id: str,
    findings: list,
    *,
    project_id: str = 'dark_factory',
    status: str = 'completed',
    stage: str = 'memory_consolidator',
) -> dict:
    blob = {
        stage: {'stage': stage, 'items_flagged': findings},
        '_error': {'error_type': 'x', 'error_message': 'y', 'failed_stage': None},
        '_resume': {'count': 1, 'last_stage': stage},
    }
    return {
        'id': run_id,
        'project_id': project_id,
        'status': status,
        'stage_reports': json.dumps(blob),
    }


def _ids(citers: list[FindingCiter]) -> list[tuple[str, str | None]]:
    return [(c.run_id, c.finding_id) for c in citers]


class TestCollectFindingCiters:
    def test_returns_one_citer_per_citing_finding_with_evidence(self):
        rows = [
            _row('run-a', [_finding('f-1'), _finding('f-2', flag_type='contradiction')]),
            _row('run-b', [_finding('f-3')], project_id='reify', stage='integrity_check'),
        ]

        citers = collect_finding_citers(rows, MEMORY_ID)

        assert citers == [
            FindingCiter(
                'run-a', 'dark_factory', 'completed', 'memory_consolidator', 'f-1',
                'stale_memory', 'review it',
            ),
            FindingCiter(
                'run-a', 'dark_factory', 'completed', 'memory_consolidator', 'f-2',
                'contradiction', 'review it',
            ),
            FindingCiter(
                'run-b', 'reify', 'completed', 'integrity_check', 'f-3',
                'stale_memory', 'review it',
            ),
        ]
        assert citers[0].as_dict() == {
            'run_id': 'run-a',
            'project_id': 'dark_factory',
            'run_status': 'completed',
            'stage': 'memory_consolidator',
            'finding_id': 'f-1',
            'flag_type': 'stale_memory',
            'suggested_action': 'review it',
        }
        assert all(set(c.as_dict()) == CITER_KEYS for c in citers)

    def test_suggested_action_is_carried_verbatim(self):
        action = f'Delete Mem0 memory {MEMORY_ID}; keep {OTHER_ID}'
        rows = [_row('run-a', [_finding('f-1', suggested_action=action)])]

        (citer,) = collect_finding_citers(rows, MEMORY_ID)

        assert citer.suggested_action == action
        assert citer.as_dict()['suggested_action'] == action

    @pytest.mark.parametrize('action', [None, 42, ['delete', MEMORY_ID]])
    def test_non_string_suggested_action_becomes_none(self, action):
        rows = [_row('run-a', [_finding('f-1') | {'suggested_action': action}])]

        (citer,) = collect_finding_citers(rows, MEMORY_ID)

        assert citer.suggested_action is None

    def test_absent_suggested_action_becomes_none(self):
        finding = _finding('f-1')
        del finding['suggested_action']

        (citer,) = collect_finding_citers([_row('run-a', [finding])], MEMORY_ID)

        assert citer.suggested_action is None

    def test_finding_citing_a_different_id_is_not_returned(self):
        rows = [_row('run-a', [_finding('f-1', cited=[_citation(OTHER_ID)])])]

        assert collect_finding_citers(rows, MEMORY_ID) == []

    def test_prose_mention_is_not_a_citation(self):
        rows = [
            _row(
                'run-a',
                [
                    _finding(
                        'f-1',
                        cited=[],
                        description=f'memory {MEMORY_ID} looks stale',
                        suggested_action=f'delete {MEMORY_ID}',
                    )
                ],
            )
        ]

        assert collect_finding_citers(rows, MEMORY_ID) == []

    def test_truthy_superseded_by_is_not_live(self):
        rows = [
            _row(
                'run-a',
                [
                    _finding('superseded', superseded_by='f-9'),
                    _finding('explicit-none', superseded_by=None),
                    _finding('absent'),
                ],
            )
        ]

        assert _ids(collect_finding_citers(rows, MEMORY_ID)) == [
            ('run-a', 'explicit-none'),
            ('run-a', 'absent'),
        ]

    def test_run_status_never_gates_and_is_carried_verbatim(self):
        statuses = ['completed', 'failed', 'interrupted', 'running']
        rows = [
            _row(f'run-{status}', [_finding(f'f-{status}')], status=status)
            for status in statuses
        ]

        citers = collect_finding_citers(rows, MEMORY_ID)

        assert [c.run_status for c in citers] == statuses

    def test_matching_is_case_insensitive(self):
        rows = [_row('run-a', [_finding('f-1', cited=[_citation(MEMORY_ID.upper())])])]

        assert _ids(collect_finding_citers(rows, MEMORY_ID)) == [('run-a', 'f-1')]

    def test_citation_failures_alone_are_not_a_citation(self):
        dropped = _finding(
            'dropped',
            cited=[],
            citation_failures=[{'memory_id': MEMORY_ID, 'reason': 'memory_not_found'}],
        )
        kept = _finding(
            'kept',
            citation_failures=[{'memory_id': MEMORY_ID, 'reason': 'verification_error'}],
        )
        rows = [_row('run-a', [dropped, kept])]

        assert _ids(collect_finding_citers(rows, MEMORY_ID)) == [('run-a', 'kept')]

    def test_citing_finding_without_finding_id_is_kept(self):
        rows = [_row('run-a', [_finding(None)])]

        citers = collect_finding_citers(rows, MEMORY_ID)

        assert len(citers) == 1
        assert citers[0].finding_id is None
        assert citers[0].as_dict()['finding_id'] is None

    def test_non_mem0_store_is_ignored(self):
        rows = [_row('run-a', [_finding('f-1', cited=[_citation(store='graphiti')])])]

        assert collect_finding_citers(rows, MEMORY_ID) == []

    def test_shapes_that_cannot_hold_this_citation_are_tolerated(self):
        good = _row('run-good', [_finding('f-good')])
        rows = [
            {'id': 'run-none', 'project_id': 'p', 'status': 'completed', 'stage_reports': None},
            {
                'id': 'run-shapes',
                'project_id': 'p',
                'status': 'completed',
                'stage_reports': json.dumps(
                    {
                        '_error': f'a bare string stage value naming {MEMORY_ID}',
                        'no_items': {'stage': 'no_items'},
                        'other_id_not_a_list': {'stage': 'x', 'items_flagged': {'f': OTHER_ID}},
                        'mixed': {
                            'stage': 'mixed',
                            'items_flagged': [
                                f'a bare string finding naming {MEMORY_ID}',
                                None,
                                _finding('bare-string', cited=[MEMORY_ID]),
                                _finding('no-citations', cited=None) | {'cited_memories': None},
                                _finding('other-id', cited=None) | {'cited_memories': OTHER_ID},
                            ],
                        },
                    }
                ),
            },
            {
                'id': 'run-other-id-bad-json',
                'project_id': 'p',
                'status': 'completed',
                'stage_reports': f'{{not json {OTHER_ID}',
            },
            {'id': 'run-list-blob', 'project_id': 'p', 'status': 'completed', 'stage_reports': '[1, 2]'},
            good,
        ]

        assert _ids(collect_finding_citers(rows, MEMORY_ID)) == [('run-good', 'f-good')]

    @pytest.mark.parametrize(
        'stage_reports',
        [
            f'{{not json {MEMORY_ID}',
            f'{{not json {MEMORY_ID.upper()}',
            json.dumps([_finding('f-1')]),
            json.dumps({'s': {'stage': 's', 'items_flagged': {'f-1': _finding('f-1')}}}),
            json.dumps({'s': {'stage': 's', 'items_flagged': [
                _finding('f-1', cited=None) | {'cited_memories': MEMORY_ID},
            ]}}),
        ],
        ids=[
            'undecodable',
            'undecodable-upper-case',
            'blob-not-an-object',
            'items-flagged-not-a-list',
            'cited-memories-not-a-list',
        ],
    )
    def test_unreadable_shape_naming_the_id_fails_closed(self, stage_reports):
        row = {'id': 'run-bad', 'project_id': 'p', 'status': 'completed', 'stage_reports': stage_reports}

        with pytest.raises(UnreadableFindingCitation, match='run-bad'):
            collect_finding_citers([_row('run-good', [_finding('f-good')]), row], MEMORY_ID)


class TestCollectFindingCitersMany:
    def test_every_id_is_a_key_and_a_shared_run_counts_for_each(self):
        rows = [
            _row('run-a', [_finding('f-1', cited=[_citation(MEMORY_ID), _citation(OTHER_ID)])]),
            _row('run-b', [_finding('f-2', cited=[_citation(OTHER_ID)])]),
        ]

        citers = collect_finding_citers_many(rows, [MEMORY_ID, OTHER_ID, THIRD_ID])

        assert {memory_id: _ids(found) for memory_id, found in citers.items()} == {
            MEMORY_ID: [('run-a', 'f-1')],
            OTHER_ID: [('run-a', 'f-1'), ('run-b', 'f-2')],
            THIRD_ID: [],
        }

    def test_unreadable_shape_naming_any_requested_id_fails_closed(self):
        row = {'id': 'run-bad', 'project_id': 'p', 'status': 'completed', 'stage_reports': f'{{{OTHER_ID}'}

        with pytest.raises(UnreadableFindingCitation, match=OTHER_ID):
            collect_finding_citers_many([row], [MEMORY_ID, OTHER_ID])


F_MOTIVATING = '15327e28-aaaa-4bbb-8ccc-000000000001'
F_OTHER = '4d2c9b10-dddd-4eee-8fff-000000000002'
F_THIRD = '8e7f6a5b-1111-4222-8333-000000000003'


def _citer(finding_id: str | None, run_id: str = 'run-a', action: str | None = None) -> FindingCiter:
    return FindingCiter(
        run_id=run_id,
        project_id='dark_factory',
        run_status='completed',
        stage='memory_consolidator',
        finding_id=finding_id,
        flag_type='stale_memory',
        suggested_action=action,
    )


class TestSplitMotivatingCiters:
    def test_named_citer_is_motivating_and_order_is_preserved(self):
        citers = [
            _citer(F_OTHER, 'run-1'),
            _citer(F_MOTIVATING, 'run-2'),
            _citer(F_THIRD, 'run-3'),
            _citer(F_MOTIVATING, 'run-4'),
        ]

        other, motivating = split_motivating_citers(citers, {F_MOTIVATING})

        assert other == [citers[0], citers[2]]
        assert motivating == [citers[1], citers[3]]

    def test_matching_is_case_insensitive(self):
        citers = [_citer(F_MOTIVATING), _citer(F_OTHER)]

        other, motivating = split_motivating_citers(citers, [F_MOTIVATING.upper()])

        assert other == [citers[1]]
        assert motivating == [citers[0]]

    def test_upper_case_finding_id_matches_a_lower_case_name(self):
        citers = [_citer(F_MOTIVATING.upper())]

        other, motivating = split_motivating_citers(citers, [F_MOTIVATING])

        assert (other, motivating) == ([], citers)

    @pytest.mark.parametrize('names', [[], [F_MOTIVATING], ['None', '']])
    def test_id_less_citer_is_never_motivating(self, names):
        citers = [_citer(None), _citer(F_MOTIVATING)]

        other, motivating = split_motivating_citers(citers, names)

        assert citers[0] in other
        assert all(c.finding_id is not None for c in motivating)

    def test_empty_name_set_leaves_every_citer_other(self):
        citers = [_citer(F_MOTIVATING), _citer(None), _citer(F_OTHER)]

        assert split_motivating_citers(citers, frozenset()) == (citers, [])

    def test_unmatched_name_is_inert(self):
        citers = [_citer(F_MOTIVATING), _citer(F_OTHER)]

        assert split_motivating_citers(citers, [F_THIRD]) == (citers, [])

    def test_accepts_any_iterable_of_citers(self):
        citers = [_citer(F_MOTIVATING), _citer(F_OTHER)]

        other, motivating = split_motivating_citers(iter(citers), (F_MOTIVATING,))

        assert (other, motivating) == ([citers[1]], [citers[0]])

    def test_reviewers_case_naming_the_recommending_finding_leaves_the_other(self):
        rows = [
            _row(
                'run-n',
                [_finding(F_MOTIVATING, suggested_action=f'Delete {MEMORY_ID}; keep {OTHER_ID}')],
                stage='integrity_check',
            ),
            _row(
                'run-m',
                [_finding(F_OTHER, suggested_action='cite it as evidence for a contradiction')],
                project_id='reify',
            ),
        ]
        citers = collect_finding_citers(rows, MEMORY_ID)

        other, motivating = split_motivating_citers(citers, [F_MOTIVATING])

        assert [c.finding_id for c in other] == [F_OTHER]
        assert [c.finding_id for c in motivating] == [F_MOTIVATING]
        assert motivating[0].suggested_action == f'Delete {MEMORY_ID}; keep {OTHER_ID}'


def _journal(
    rows: list | None = None, *, side_effect: BaseException | None = None
) -> MagicMock:
    journal = MagicMock(spec=ReconciliationJournal)
    journal.find_runs_citing_memory = AsyncMock(
        return_value=rows or [], side_effect=side_effect
    )
    journal.find_runs_citing_any = AsyncMock(
        return_value=rows or [], side_effect=side_effect
    )
    return journal


class TestScanFindingCitations:
    @pytest.mark.asyncio
    async def test_returns_live_citers_for_a_cited_memory(self):
        journal = _journal([_row('run-a', [_finding('f-1')])])

        citers = await scan_finding_citations(journal, MEMORY_ID)

        assert _ids(citers) == [('run-a', 'f-1')]
        journal.find_runs_citing_memory.assert_awaited_once_with(MEMORY_ID)

    @pytest.mark.asyncio
    async def test_prose_only_superset_is_narrowed_to_nothing(self):
        prose = _finding('f-1', cited=[], description=f'see {MEMORY_ID}')
        journal = _journal([_row('run-a', [prose])])

        assert await scan_finding_citations(journal, MEMORY_ID) == []
        journal.find_runs_citing_memory.assert_awaited_once_with(MEMORY_ID)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('fragment', ['0537dbec', '%', ''])
    async def test_non_uuid_id_never_reaches_the_corpus(self, fragment):
        journal = _journal([_row('run-a', [_finding('f-1')])])

        assert await scan_finding_citations(journal, fragment) == []
        journal.find_runs_citing_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_journal_failure_propagates(self):
        journal = _journal(side_effect=RuntimeError('database is locked'))

        with pytest.raises(RuntimeError, match='database is locked'):
            await scan_finding_citations(journal, MEMORY_ID)

    @pytest.mark.asyncio
    async def test_unreadable_row_propagates(self):
        bad = {'id': 'run-bad', 'project_id': 'p', 'status': 'completed', 'stage_reports': f'{{{MEMORY_ID}'}
        journal = _journal([bad])

        with pytest.raises(UnreadableFindingCitation):
            await scan_finding_citations(journal, MEMORY_ID)


class TestScanFindingCitationsMany:
    @pytest.mark.asyncio
    async def test_one_read_for_the_whole_set(self):
        journal = _journal([
            _row('run-a', [_finding('f-1')]),
            _row('run-b', [_finding('f-2', cited=[_citation(OTHER_ID)])]),
        ])

        citers = await scan_finding_citations_many(journal, [MEMORY_ID, OTHER_ID, THIRD_ID])

        assert {memory_id: _ids(found) for memory_id, found in citers.items()} == {
            MEMORY_ID: [('run-a', 'f-1')],
            OTHER_ID: [('run-b', 'f-2')],
            THIRD_ID: [],
        }
        journal.find_runs_citing_any.assert_awaited_once_with([MEMORY_ID, OTHER_ID, THIRD_ID])
        journal.find_runs_citing_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_non_uuid_ids_answer_empty_and_never_reach_the_corpus(self):
        journal = _journal([_row('run-a', [_finding('f-1')])])

        citers = await scan_finding_citations_many(journal, ['0537dbec', '%', MEMORY_ID])

        assert {memory_id: _ids(found) for memory_id, found in citers.items()} == {
            '0537dbec': [],
            '%': [],
            MEMORY_ID: [('run-a', 'f-1')],
        }
        journal.find_runs_citing_any.assert_awaited_once_with([MEMORY_ID])

    @pytest.mark.asyncio
    async def test_no_read_when_no_id_is_concrete(self):
        journal = _journal([_row('run-a', [_finding('f-1')])])

        assert await scan_finding_citations_many(journal, ['0537dbec', '']) == {
            '0537dbec': [],
            '': [],
        }
        journal.find_runs_citing_any.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_journal_failure_propagates(self):
        journal = _journal(side_effect=RuntimeError('database is locked'))

        with pytest.raises(RuntimeError, match='database is locked'):
            await scan_finding_citations_many(journal, [MEMORY_ID])
