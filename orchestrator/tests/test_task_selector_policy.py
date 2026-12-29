"""The task-role selector's policy dimension: which legs a blanket trigger runs whole (task 8396)."""
from __future__ import annotations

import pytest

from orchestrator.task_selector_config import BlanketScope, BlanketTrigger
from orchestrator.task_selector_policy import blanket_legs, registry_sha

_LEGS = ('orchestrator', 'shared', 'fused-memory', 'tests/scripts')


def _trigger(glob: str, scope: BlanketScope) -> BlanketTrigger:
    return BlanketTrigger(glob=glob, scope=scope)


class TestBlanketLegs:
    def test_an_all_trigger_fires_for_every_leg(self):
        fired = blanket_legs((_trigger('*/uv.lock', BlanketScope.ALL),), ['shared/uv.lock'], _LEGS)

        assert fired == {leg: 'shared/uv.lock' for leg in _LEGS}

    def test_an_owner_trigger_fires_only_for_the_owning_leg(self):
        path = 'orchestrator/src/orchestrator/prompts/x.md'

        fired = blanket_legs((_trigger('*prompts/*', BlanketScope.OWNER),), [path], _LEGS)

        assert fired == {'orchestrator': path}

    def test_the_longest_prefix_owns_the_matched_path(self):
        path = 'tests/scripts/data/seed.json'

        fired = blanket_legs((_trigger('*/data/*', BlanketScope.OWNER),), [path], ('', 'tests', 'tests/scripts'))

        assert fired == {'tests/scripts': path}

    def test_the_root_leg_owns_a_path_no_other_leg_owns(self):
        fired = blanket_legs((_trigger('pyproject.toml', BlanketScope.OWNER),), ['pyproject.toml'], ('', 'shared'))

        assert fired == {'': 'pyproject.toml'}

    def test_an_owner_match_no_leg_owns_fires_nothing(self):
        fired = blanket_legs((_trigger('*.toml', BlanketScope.OWNER),), ['reify/pyproject.toml'], _LEGS)

        assert fired == {}

    def test_a_sibling_sharing_a_string_prefix_does_not_own(self):
        fired = blanket_legs((_trigger('*.toml', BlanketScope.OWNER),), ['shared-x/pyproject.toml'], ('shared',))

        assert fired == {}

    @pytest.mark.parametrize(('glob', 'path'), [
        ('*/uv.lock', 'orchestrator/uv.lock'),
        ('*prompts/*', 'orchestrator/src/orchestrator/prompts/x.md'),
        ('*.lock', 'a/b/c.lock'),
    ])
    def test_a_star_crosses_slashes(self, glob, path):
        assert blanket_legs((_trigger(glob, BlanketScope.ALL),), [path], ('shared',)) == {'shared': path}

    def test_the_match_is_case_sensitive(self):
        assert blanket_legs((_trigger('*/UV.LOCK', BlanketScope.ALL),), ['shared/uv.lock'], ('shared',)) == {}

    def test_no_match_fires_nothing(self):
        assert blanket_legs((_trigger('*/uv.lock', BlanketScope.ALL),), ['shared/src/x.py'], _LEGS) == {}

    def test_no_triggers_fire_nothing(self):
        assert blanket_legs((), ['shared/uv.lock'], _LEGS) == {}

    def test_each_leg_names_the_first_diff_path_that_fired_it(self):
        triggers = (_trigger('*/uv.lock', BlanketScope.ALL), _trigger('*.toml', BlanketScope.OWNER))

        fired = blanket_legs(triggers, ['shared/pyproject.toml', 'orchestrator/uv.lock'], _LEGS)

        assert fired == {
            'shared': 'shared/pyproject.toml',
            'orchestrator': 'orchestrator/uv.lock',
            'fused-memory': 'orchestrator/uv.lock',
            'tests/scripts': 'orchestrator/uv.lock',
        }


class TestRegistrySha:
    _TRIGGERS = (_trigger('*/uv.lock', BlanketScope.ALL), _trigger('*prompts/*', BlanketScope.OWNER))

    def test_stable_across_calls(self):
        assert registry_sha(self._TRIGGERS) == registry_sha(tuple(self._TRIGGERS))

    def test_a_sha256_hex_digest(self):
        sha = registry_sha(self._TRIGGERS)

        assert len(sha) == 64
        assert int(sha, 16) >= 0

    @pytest.mark.parametrize('changed', [
        (_trigger('*/uv.lock', BlanketScope.OWNER), _trigger('*prompts/*', BlanketScope.OWNER)),
        (_trigger('*/poetry.lock', BlanketScope.ALL), _trigger('*prompts/*', BlanketScope.OWNER)),
        (_trigger('*/uv.lock', BlanketScope.ALL),),
    ])
    def test_changes_with_any_glob_or_scope(self, changed):
        assert registry_sha(changed) != registry_sha(self._TRIGGERS)

    def test_no_triggers_have_the_sha_of_the_empty_registry(self):
        assert registry_sha(()) == registry_sha([])
        assert registry_sha(()) != registry_sha(self._TRIGGERS)
