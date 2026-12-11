"""The landed-files index's query, row types and ranking (PRD C5), with no I/O."""

from __future__ import annotations

import pytest

from fused_memory.backends.landed_files_index import (
    DEFAULT_LANDED_FILES_LIMIT,
    LANDED_FILES_LIMIT_CAP,
    MAX_LANDED_FILES_PATHS,
    LandedFileHit,
    LandedFilesQuery,
    Landing,
    parse_landed_files_query,
    rank_landed_tasks,
)

SHA_A = 'a' * 40
SHA_B = 'b' * 40
EARLY = '2026-12-01T08:00:00.000Z'
LATE = '2026-12-02T08:00:00.000Z'


def _query(**overrides: object) -> LandedFilesQuery:
    return parse_landed_files_query(**{'paths': ['p.py'], **overrides})


def _hit(task_id: int, path: str, *, commit: str = SHA_A, landed_at: str = EARLY) -> LandedFileHit:
    return LandedFileHit(task_id=task_id, path=path, commit_sha=commit, landed_at=landed_at)


def _facts(*task_ids: int) -> dict[int, tuple[str, str]]:
    return {task_id: (f'task {task_id}', 'done') for task_id in task_ids}


class TestParseLandedFilesQuery:
    def test_duplicate_paths_collapse_keeping_first_seen_order(self):
        assert _query(paths=['b.py', 'a.py', 'b.py']).paths == ('b.py', 'a.py')

    def test_the_path_bound_is_inclusive(self):
        paths = [f'p{i}.py' for i in range(MAX_LANDED_FILES_PATHS)]
        assert len(_query(paths=paths + paths[:3]).paths) == 200

    def test_one_path_over_the_bound_names_the_bound_and_the_count(self):
        with pytest.raises(ValueError) as excinfo:
            _query(paths=[f'p{i}.py' for i in range(201)])
        assert '200' in str(excinfo.value) and '201' in str(excinfo.value)

    @pytest.mark.parametrize('bad', ['', '   ', 7])
    def test_a_bad_path_is_named(self, bad):
        with pytest.raises(ValueError) as excinfo:
            _query(paths=['ok.py', bad])
        assert repr(bad) in str(excinfo.value)

    def test_paths_must_be_a_list(self):
        with pytest.raises(ValueError):
            _query(paths='a.py')

    def test_since_none_stays_none(self):
        assert _query(since=None).since is None

    @pytest.mark.parametrize('since', ['2026-12-01T10:00:00+02:00', '2026-12-01T08:00:00Z'])
    def test_since_is_rendered_in_task_store_form(self, since):
        assert _query(since=since).since == '2026-12-01T08:00:00.000Z'

    @pytest.mark.parametrize('since', ['2026-12-01T10:00:00', 'yesterday'])
    def test_a_naive_or_unparseable_since_is_named(self, since):
        with pytest.raises(ValueError) as excinfo:
            _query(since=since)
        assert since in str(excinfo.value)

    def test_exclude_ids_default_to_empty(self):
        assert _query(exclude_task_ids=None).exclude_task_ids == frozenset()

    def test_exclude_ids_accept_numeric_strings_and_ints(self):
        assert _query(exclude_task_ids=['7', 8]).exclude_task_ids == frozenset({7, 8})

    @pytest.mark.parametrize('bad', ['7.1', 'x', 0, True])
    def test_a_bad_exclude_id_raises(self, bad):
        with pytest.raises(ValueError):
            _query(exclude_task_ids=[bad])

    def test_limit_defaults(self):
        assert _query().limit == DEFAULT_LANDED_FILES_LIMIT == 20

    @pytest.mark.parametrize('bad', [0, -1, '5', 2.0, True])
    def test_a_bad_limit_raises(self, bad):
        with pytest.raises(ValueError):
            _query(limit=bad)

    def test_a_large_limit_is_clamped(self):
        assert _query(limit=500).limit == LANDED_FILES_LIMIT_CAP == 100

    def test_the_query_enforces_the_path_bound_at_construction_too(self):
        with pytest.raises(ValueError) as excinfo:
            LandedFilesQuery(
                paths=tuple(f'p{i}.py' for i in range(201)),
                since=None, exclude_task_ids=frozenset(), limit=20,
            )
        assert '200' in str(excinfo.value) and '201' in str(excinfo.value)


class TestLanding:
    @pytest.mark.parametrize('commit', ['abcdef1', 'ABCDEF1', SHA_A])
    def test_accepts_an_abbreviated_or_full_hex_commit(self, commit):
        assert Landing(task_id=1, commit_sha=commit, landed_at=EARLY, paths=()).commit_sha == commit

    def test_paths_deduplicate(self):
        landing = Landing(task_id=1, commit_sha=SHA_A, landed_at=EARLY, paths=('a', 'b', 'a'))
        assert landing.paths == ('a', 'b')

    @pytest.mark.parametrize(
        'fields',
        [
            {'task_id': 0},
            {'commit_sha': ''},
            {'commit_sha': '--output=/tmp/x'},
            {'commit_sha': 'abc12'},
            {'commit_sha': 'g' * 40},
            {'commit_sha': 'a' * 41},
            {'landed_at': '2026-12-01T08:00:00+00:00'},
            {'paths': ('a', '')},
        ],
    )
    def test_refuses_a_malformed_landing(self, fields):
        with pytest.raises(ValueError):
            Landing(**{'task_id': 1, 'commit_sha': SHA_A, 'landed_at': EARLY, 'paths': ('a',), **fields})


class TestRankLandedTasks:
    def test_a_busy_path_weighs_less_than_a_path_one_task_landed_on(self):
        x, y = 1, 2
        others = range(3, 12)
        hits = [_hit(x, 'busy.py'), *(_hit(t, 'busy.py') for t in others), _hit(y, 'y.py')]
        entries, omitted = rank_landed_tasks(hits, _facts(x, y), _query(paths=['busy.py', 'y.py']))
        assert [entry['task_id'] for entry in entries] == ['2', '1']
        assert entries[0]['score'] == pytest.approx(1.0)
        assert entries[1]['score'] == pytest.approx(0.1)
        assert omitted == 0

    def test_a_task_on_two_paths_scores_the_sum(self):
        hits = [_hit(1, 'b.py'), _hit(1, 'a.py'), _hit(1, 'a.py', commit=SHA_B), _hit(2, 'b.py')]
        [first, _] = rank_landed_tasks(hits, _facts(1, 2), _query(paths=['a.py', 'b.py']))[0]
        assert first['task_id'] == '1'
        assert first['score'] == pytest.approx(1.5)
        assert first['matched_paths'] == ['a.py', 'b.py']

    def test_an_excluded_task_still_counts_in_the_denominator(self):
        hits = [_hit(1, 'shared.py'), _hit(2, 'shared.py')]
        entries, _ = rank_landed_tasks(
            hits, _facts(1, 2), _query(paths=['shared.py'], exclude_task_ids=[1]),
        )
        assert [(e['task_id'], e['score']) for e in entries] == [('2', pytest.approx(0.5))]

    def test_a_removed_task_is_absent_but_counts_in_the_denominator(self):
        hits = [_hit(1, 'shared.py'), _hit(2, 'shared.py')]
        entries, omitted = rank_landed_tasks(hits, _facts(2), _query(paths=['shared.py']))
        assert [(e['task_id'], e['score']) for e in entries] == [('2', pytest.approx(0.5))]
        assert omitted == 0

    def test_the_later_landing_is_reported(self):
        hits = [_hit(1, 'a.py', commit=SHA_B, landed_at=LATE), _hit(1, 'a.py', commit=SHA_A)]
        [entry] = rank_landed_tasks(hits, _facts(1), _query(paths=['a.py']))[0]
        assert (entry['commit'], entry['landed_at']) == (SHA_B, LATE)

    def test_ordering_is_score_then_recency_then_id(self):
        hits = [
            _hit(5, 'solo.py'),
            _hit(3, 'pair.py'), _hit(4, 'pair.py', landed_at=LATE),
            _hit(1, 'other.py'), _hit(2, 'other.py'),
        ]
        entries, _ = rank_landed_tasks(
            hits, _facts(1, 2, 3, 4, 5), _query(paths=['solo.py', 'pair.py', 'other.py']),
        )
        assert [entry['task_id'] for entry in entries] == ['5', '4', '1', '2', '3']

    def test_limit_cuts_the_list_and_counts_the_rest(self):
        hits = [_hit(1, 'a.py'), _hit(2, 'b.py'), _hit(3, 'c.py')]
        entries, omitted = rank_landed_tasks(
            hits, _facts(1, 2, 3), _query(paths=['a.py', 'b.py', 'c.py'], limit=1),
        )
        assert len(entries) == 1
        assert omitted == 2

    def test_an_entry_carries_exactly_the_reply_keys(self):
        [entry] = rank_landed_tasks([_hit(1, 'a.py')], _facts(1), _query(paths=['a.py']))[0]
        assert entry == {
            'task_id': '1',
            'title': 'task 1',
            'status': 'done',
            'commit': SHA_A,
            'landed_at': EARLY,
            'matched_paths': ['a.py'],
            'score': pytest.approx(1.0),
        }
