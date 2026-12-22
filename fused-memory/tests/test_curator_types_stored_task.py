"""The stored-task readers in curator_types: title, files, and the corpus embedding text they compose."""

from __future__ import annotations

import pytest
from _curator_helpers import capture_embedding_cuts, embedding_cut_subjects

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

    def test_metadata_files_to_modify_contributes_nothing(self):
        """The retired metadata.files_to_modify is never read (D4)."""
        task = {'id': '1', 'metadata': {'files_to_modify': ['src/a.py']}}
        assert stored_task_files(task) == []

    def test_metadata_files_int_declares_nothing(self):
        task = {'id': '1', 'metadata': {'files': 5}}
        assert stored_task_files(task) == []

    def test_metadata_files_dict_declares_nothing(self):
        """A dict value's keys are never paths."""
        task = {'id': '1', 'metadata': {'files': {'a/b.py': 1}}}
        assert stored_task_files(task) == []

    def test_metadata_files_str_is_one_path(self):
        task = {'id': '1', 'metadata': {'files': 'src/a.py'}}
        assert stored_task_files(task) == ['src/a.py']

    def test_malformed_top_level_value_declares_nothing(self):
        task = {'id': '1', 'files_to_modify': 5}
        assert stored_task_files(task) == []

    def test_string_coerced_to_single_item_list(self):
        task = {'id': '1', 'files_to_modify': 'src/only.py'}
        assert stored_task_files(task) == ['src/only.py']

    def test_empty(self):
        assert stored_task_files({'id': '1'}) == []

    def test_filters_empty_strings(self):
        task = {'id': '1', 'files_to_modify': ['', 'src/a.py', None, '']}
        assert stored_task_files(task) == ['src/a.py']

    def test_top_level_entries_follow_the_metadata_arm_s_rule(self):
        """Both arms read a path list one way: blank and non-str entries are dropped, never str()-coerced."""
        entries = ['  ', 7, 'src/a.py', ['src/b.py']]

        assert stored_task_files({'id': '1', 'files_to_modify': entries}) == ['src/a.py']
        assert stored_task_files({'id': '1', 'metadata': {'files': entries}}) == ['src/a.py']

    def test_a_blank_top_level_str_declares_nothing(self):
        assert stored_task_files({'id': '1', 'files_to_modify': '   '}) == []

    def test_a_non_mapping_metadata_declares_nothing(self):
        assert stored_task_files({'id': '1', 'metadata': '{"files": ["a.py"]}'}) == []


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

        assert embedding_cut_subjects(caplog) == ['42']
