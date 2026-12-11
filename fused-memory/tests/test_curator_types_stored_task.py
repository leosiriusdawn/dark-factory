"""The stored-task readers in curator_types: title, files, and the corpus embedding text they compose."""

from __future__ import annotations

import pytest
from _curator_helpers import capture_embedding_cuts, embedding_cuts

from fused_memory.middleware.curator_types import (
    embedding_text,
    stored_task_embedding_text,
    stored_task_files,
    stored_task_title,
)

_OVER_THE_BOUND = 60_000


class TestStoredTaskTitle:
    def test_the_title_is_stripped(self):
        assert stored_task_title({'id': '1', 'title': '  Fix the parser \n'}) == 'Fix the parser'

    @pytest.mark.parametrize('title', [None, '', '   '], ids=['none', 'empty', 'blank'])
    def test_a_missing_or_blank_title_is_empty(self, title):
        assert stored_task_title({'id': '1', 'title': title}) == ''

    def test_an_absent_title_is_empty(self):
        assert stored_task_title({'id': '1'}) == ''


class TestTaskFiles:
    def test_direct_files_to_modify(self):
        task = {'id': '1', 'files_to_modify': ['src/a.py', 'src/b.py']}
        assert stored_task_files(task) == ['src/a.py', 'src/b.py']

    def test_fallback_to_metadata_files(self):
        task = {'id': '1', 'metadata': {'files': ['crates/reify-compiler/src']}}
        assert stored_task_files(task) == ['crates/reify-compiler/src']

    def test_metadata_files_to_modify_fallback(self):
        task = {'id': '1', 'metadata': {'files_to_modify': ['src/a.py']}}
        assert stored_task_files(task) == ['src/a.py']

    def test_string_coerced_to_single_item_list(self):
        task = {'id': '1', 'files_to_modify': 'src/only.py'}
        assert stored_task_files(task) == ['src/only.py']

    def test_empty(self):
        assert stored_task_files({'id': '1'}) == []

    def test_filters_empty_strings(self):
        task = {'id': '1', 'files_to_modify': ['', 'src/a.py', None, '']}
        assert stored_task_files(task) == ['src/a.py']


class TestStoredTaskEmbeddingText:
    def test_it_composes_title_description_and_files(self):
        task = {'id': '1', 'title': ' T ', 'description': 'D', 'files_to_modify': ['a.py']}

        assert stored_task_embedding_text(task) == embedding_text('T', 'D', ['a.py']) == 'T\n\nD\n\na.py'

    def test_a_missing_description_contributes_nothing(self):
        assert stored_task_embedding_text({'id': '1', 'title': 'T', 'description': None}) == 'T'

    @pytest.mark.parametrize('task', [{'id': '1'}, {'id': '1', 'title': '  '}], ids=['absent', 'blank'])
    def test_an_untitled_task_has_no_text(self, task):
        assert stored_task_embedding_text(task) is None

    def test_a_cut_names_the_task_id_as_its_subject(self, caplog):
        capture_embedding_cuts(caplog)

        stored_task_embedding_text({'id': 42, 'title': 'T', 'description': 'x' * _OVER_THE_BOUND})

        [record] = embedding_cuts(caplog)
        assert record.__dict__['subject'] == '42'
