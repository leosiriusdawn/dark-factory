"""Tests for orchestrator.env_probe_seam: one env probe made comparable across hosts."""

from __future__ import annotations

import dataclasses

import pytest

from orchestrator.env_probe_seam import (
    EnvProbeSeam,
    ProjectRoots,
    home_relative,
    require_project_root,
    usable_home,
)

LOCAL = '/home/leo/src/scp'
REMOTE = '/home/verify/src/scp'


class TestProjectRootsRebase:
    def test_an_element_equal_to_the_local_root_becomes_the_remote_root(self):
        roots = ProjectRoots(LOCAL, REMOTE)
        rebased = roots.rebase(['sh', '-c', '<script>', 'sh', LOCAL])
        assert rebased == ['sh', '-c', '<script>', 'sh', REMOTE]

    def test_an_element_under_the_local_root_is_re_rooted(self):
        roots = ProjectRoots(LOCAL, REMOTE)
        assert roots.rebase([f'{LOCAL}/sub/x']) == [f'{REMOTE}/sub/x']

    def test_a_sibling_sharing_the_prefix_is_unchanged(self):
        roots = ProjectRoots(LOCAL, REMOTE)
        assert roots.rebase([f'{LOCAL}-other']) == [f'{LOCAL}-other']

    def test_a_root_embedded_in_a_larger_element_is_unchanged(self):
        roots = ProjectRoots(LOCAL, REMOTE)
        script = f'cd {LOCAL} && x'
        assert roots.rebase(['sh', '-c', script]) == ['sh', '-c', script]

    def test_argv_without_the_root_is_equal_and_the_input_is_not_mutated(self):
        roots = ProjectRoots(LOCAL, REMOTE)
        argv = ['uv', 'python', 'find']
        before = list(argv)
        assert roots.rebase(argv) == before
        rooted = ['x', LOCAL]
        roots.rebase(rooted)
        assert rooted == ['x', LOCAL]

    def test_a_trailing_slash_on_either_root_is_tolerated(self):
        assert ProjectRoots('/a/p/', '/b/p').rebase(['/a/p/x']) == ['/b/p/x']
        assert ProjectRoots('/a/p', '/b/p/').rebase(['/a/p/x', '/a/p']) == [
            '/b/p/x',
            '/b/p',
        ]


class TestProjectRootsValidation:
    @pytest.mark.parametrize('field', ['local', 'remote'])
    @pytest.mark.parametrize('bad', ['src/p', '/', '//', ''])
    def test_a_relative_or_root_path_is_rejected_naming_field_and_value(
        self, field, bad,
    ):
        kwargs = {'local': LOCAL, 'remote': REMOTE, field: bad}
        with pytest.raises(ValueError) as excinfo:
            ProjectRoots(**kwargs)
        message = str(excinfo.value)
        assert field in message
        assert repr(bad) in message

    def test_project_roots_is_frozen(self):
        roots = ProjectRoots(LOCAL, REMOTE)
        with pytest.raises(dataclasses.FrozenInstanceError):
            attr = 'local'
            setattr(roots, attr, '/x')


class TestHomeRelative:
    def test_an_interpreter_path_under_home_becomes_tilde_relative(self):
        value = (
            '/home/verify/.local/share/uv/python/'
            'cpython-3.11.15-linux-x86_64-gnu/bin/python3.11 3.11.15 3.50.4'
        )
        assert home_relative(value, '/home/verify') == (
            '~/.local/share/uv/python/'
            'cpython-3.11.15-linux-x86_64-gnu/bin/python3.11 3.11.15 3.50.4'
        )

    def test_the_value_equal_to_home_becomes_tilde(self):
        assert home_relative('/home/verify', '/home/verify') == '~'

    def test_home_after_equals_and_colon_is_replaced(self):
        assert home_relative(
            'PATH=/home/verify/bin:/home/verify/.local/bin', '/home/verify',
        ) == 'PATH=~/bin:~/.local/bin'

    def test_a_prefix_of_another_directory_is_unchanged(self):
        assert home_relative('/home/verifyx/bin', '/home/verify') == (
            '/home/verifyx/bin'
        )

    def test_home_not_at_a_path_start_is_unchanged(self):
        assert home_relative('/srv/home/verify/bin', '/home/verify') == (
            '/srv/home/verify/bin'
        )

    def test_an_unavailable_marker_is_unchanged(self):
        assert home_relative('<unavailable rc=127>', '/home/verify') == (
            '<unavailable rc=127>'
        )

    @pytest.mark.parametrize('home', [None, '', '/', '//', 'home/verify'])
    def test_a_degenerate_home_leaves_the_value_unchanged(self, home):
        value = '/home/verify/bin /bin'
        assert home_relative(value, home) == value

    def test_a_trailing_slash_on_home_is_tolerated(self):
        assert home_relative('/home/verify/bin', '/home/verify/') == '~/bin'


class TestUsableHome:
    @pytest.mark.parametrize(
        ('reply', 'home'),
        [
            ('/home/verify', '/home/verify'),
            ('/home/verify\n', '/home/verify'),
            ('  /home/verify/  ', '/home/verify'),
            ('/home/verify//', '/home/verify'),
        ],
    )
    def test_an_absolute_reply_is_normalised(self, reply, home):
        assert usable_home(reply) == home

    @pytest.mark.parametrize('reply', ['', '  \n', '/', '//', 'home/verify', '~'])
    def test_an_empty_relative_or_root_reply_is_no_home(self, reply):
        assert usable_home(reply) is None


class TestRequireProjectRoot:
    def test_an_absolute_path_is_returned_without_its_trailing_slash(self):
        assert require_project_root('label', '/srv/p/') == '/srv/p'
        assert require_project_root('label', '/srv/p') == '/srv/p'

    @pytest.mark.parametrize('bad', ['rel/p', '/', '//', ''])
    def test_a_relative_or_root_path_is_refused_naming_label_and_value(self, bad):
        with pytest.raises(ValueError) as excinfo:
            require_project_root('verify_runners[\'box\'].project_checkout_path', bad)
        message = str(excinfo.value)
        assert "verify_runners['box'].project_checkout_path" in message
        assert repr(bad) in message


class TestEnvProbeSeam:
    def test_the_seam_is_frozen_and_carries_run_and_home(self):
        async def run(argv, *, cwd=None):
            return 0, '', ''

        seam = EnvProbeSeam(run=run, home='/home/verify')
        assert seam.run is run
        assert seam.home == '/home/verify'
        with pytest.raises(dataclasses.FrozenInstanceError):
            attr = 'home'
            setattr(seam, attr, None)
