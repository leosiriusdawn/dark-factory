"""The ``embedder_scope`` config section: which containers the width guard and C0 treat as in scope (task 6800)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from fused_memory.config.embedder_scope import EmbedderScopeConfig, ExcludedContainerPattern
from fused_memory.config.reload import apply_reload
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.utils.validation import PathShapedProjectIdError

pytestmark = pytest.mark.medium

TRACKED_SEED_PATTERNS = [
    'evalmem_*',
    '_probe*',
    '_test_*',
    'task_curator_test_*',
    'task_dedup_*',
    'test',
    'mem0migrations',
]


class TestDefaults:
    def test_empty_by_default(self):
        scope = EmbedderScopeConfig()

        assert scope.extra_projects == []
        assert scope.excluded == []


class TestExcludedEntry:
    @pytest.mark.parametrize('missing', ['pattern', 'reason'])
    def test_missing_field_is_refused_naming_it(self, missing):
        entry = {'pattern': 'x_*', 'reason': 'why'}
        del entry[missing]

        with pytest.raises(ValidationError, match=missing):
            EmbedderScopeConfig.model_validate({'excluded': [entry]})

    @pytest.mark.parametrize('empty', ['pattern', 'reason'])
    def test_empty_field_is_refused_naming_it(self, empty):
        entry = {'pattern': 'x_*', 'reason': 'why'}
        entry[empty] = ''

        with pytest.raises(ValidationError, match=empty):
            EmbedderScopeConfig.model_validate({'excluded': [entry]})

    def test_exclusion_for_returns_first_match_in_list_order(self):
        scope = EmbedderScopeConfig(
            excluded=[
                ExcludedContainerPattern(pattern='task_curator_test_*', reason='first'),
                ExcludedContainerPattern(pattern='task_curator_*', reason='second'),
            ]
        )

        assert scope.exclusion_for('task_curator_test_x') == ExcludedContainerPattern(
            pattern='task_curator_test_*', reason='first'
        )
        second = scope.exclusion_for('task_curator_real')
        assert second is not None
        assert second.reason == 'second'
        assert scope.exclusion_for('fused_dark_factory') is None

    def test_pattern_matches_the_whole_name(self):
        scope = EmbedderScopeConfig(excluded=[ExcludedContainerPattern(pattern='test', reason='ad hoc')])

        assert scope.exclusion_for('test') is not None
        assert scope.exclusion_for('task_curator_test_x') is None


class TestExtraProjects:
    def test_entries_are_canonicalized(self):
        scope = EmbedderScopeConfig(extra_projects=['Dark-Factory'])

        assert scope.extra_projects == ['dark_factory']

    def test_path_shaped_entry_is_refused(self):
        with pytest.raises((ValidationError, PathShapedProjectIdError)):
            EmbedderScopeConfig(extra_projects=['/home/leo/src/x'])


class TestTrackedConfig:
    def test_tracked_yaml_carries_the_seed_exclusions(self):
        config = FusedMemoryConfig()

        assert [e.pattern for e in config.embedder_scope.excluded] == TRACKED_SEED_PATTERNS
        assert all(e.reason.strip() for e in config.embedder_scope.excluded)
        assert config.embedder_scope.extra_projects == []


class TestReloadTier:
    def test_embedder_scope_leaf_is_restart_required(self):
        live = FusedMemoryConfig()
        fresh = FusedMemoryConfig()
        object.__setattr__(fresh.embedder_scope, 'extra_projects', ['someone_else'])

        report = apply_reload(live, fresh)

        assert 'embedder_scope.extra_projects' in report['restart_required']
        assert 'embedder_scope.extra_projects' not in report['applied']
        assert live.embedder_scope.extra_projects == []
