"""The environment of a git child that acts on exactly one repository.

The variable names are git's external contract, so each is spelled as a literal here rather than imported.
"""

from __future__ import annotations

import pytest

from shared.contained_git_env import contained_git_env

pytestmark = pytest.mark.security_invariant

REDIRECTING = (
    'GIT_DIR',
    'GIT_WORK_TREE',
    'GIT_INDEX_FILE',
    'GIT_COMMON_DIR',
    'GIT_OBJECT_DIRECTORY',
    'GIT_ALTERNATE_OBJECT_DIRECTORIES',
    'GIT_NAMESPACE',
    'GIT_CONFIG_GLOBAL',
    'GIT_CONFIG_SYSTEM',
    'GIT_CONFIG_COUNT',
    'GIT_CONFIG_PARAMETERS',
    'GIT_CONFIG_KEY_0',
    'GIT_CONFIG_VALUE_0',
)


def test_every_redirecting_variable_is_dropped_and_the_rest_kept(tmp_path, monkeypatch):
    for name in REDIRECTING:
        monkeypatch.setenv(name, '/elsewhere')
    monkeypatch.setenv('GIT_AUTHOR_NAME', 'kept')
    monkeypatch.setenv('PATH', '/usr/bin')

    env = contained_git_env(tmp_path)

    assert not set(REDIRECTING) & set(env)
    assert (env['GIT_AUTHOR_NAME'], env['PATH']) == ('kept', '/usr/bin')


def test_c_locale_and_a_ceiling_at_the_resolved_parent(tmp_path, monkeypatch):
    monkeypatch.setenv('LC_ALL', 'de_DE.UTF-8')
    real = tmp_path / 'real' / 'repo'
    real.mkdir(parents=True)
    linked = tmp_path / 'linked'
    linked.symlink_to(real)

    env = contained_git_env(linked)

    assert (env['LC_ALL'], env['LANG']) == ('C', 'C')
    assert env['GIT_CEILING_DIRECTORIES'] == str(real.parent)
