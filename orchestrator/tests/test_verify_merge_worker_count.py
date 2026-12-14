"""The merge leg's explicit worker-count re-pin over an ini-literal ``-n`` (task 3589).

Section 1 drives the pure transform ``verify_cmd.override_ini_literal_worker_count``
through verify_cmd's public seam only. Assertions read argv TOKENS
(``shlex.split(render(...))``), never substrings.
"""

from __future__ import annotations

import shlex

import pytest

from orchestrator.verify_cmd import (
    applied_worker_count,
    override_ini_literal_worker_count,
    parse_config_command,
    render,
)

pytestmark = pytest.mark.medium

LITERAL_INI = ('-n', '8', '--dist', 'loadgroup')


def _argv(rendered: str) -> list[str]:
    return shlex.split(rendered)


class TestOverrideIniLiteralWorkerCount:
    def test_an_ini_literal_is_overridden_on_argv(self):
        cmd = parse_config_command('pytest tests/ --tb=short')

        rewritten = override_ini_literal_worker_count(cmd, LITERAL_INI, '16')

        tokens = _argv(render(rewritten))
        assert applied_worker_count(tokens) == '16'
        assert 'tests/' in tokens
        assert '--tb=short' in tokens

    @pytest.mark.parametrize(
        ('command', 'ini_addopts', 'n'),
        [
            pytest.param('pytest tests/', ('-n', 'auto', '--dist', 'loadgroup'), '16', id='ini-auto'),
            pytest.param('pytest tests/', ('-m', 'not slow'), '16', id='ini-no-worker-count'),
            pytest.param('pytest tests/', (), '16', id='ini-empty'),
            pytest.param('pytest tests/', ('-n', '0'), '16', id='ini-zero'),
            pytest.param('pytest -n 4 tests/', LITERAL_INI, '16', id='argv-n-4'),
            pytest.param('pytest -n auto tests/', LITERAL_INI, '16', id='argv-n-auto'),
            pytest.param('pytest --numprocesses=4 tests/', LITERAL_INI, '16', id='argv-numprocesses-eq'),
            pytest.param('pytest -n4 tests/', LITERAL_INI, '16', id='argv-n-attached'),
            pytest.param('pytest -p no:xdist tests/', LITERAL_INI, '16', id='argv-forced-serial'),
            pytest.param(
                'cd a && pytest tests/ && cd b && pytest tests/', LITERAL_INI, '16', id='raw-chain'
            ),
            pytest.param('ruff check .', LITERAL_INI, '16', id='not-pytest'),
            pytest.param('pytest tests/', LITERAL_INI, '', id='n-empty'),
            pytest.param('pytest tests/', LITERAL_INI, 'auto', id='n-auto'),
            pytest.param('pytest tests/', ('-n', '8', '-n', 'auto'), '16', id='ini-last-wins-auto'),
        ],
    )
    def test_returns_the_command_itself_when_no_ini_literal_governs(
        self, command, ini_addopts, n
    ):
        cmd = parse_config_command(command)

        assert override_ini_literal_worker_count(cmd, ini_addopts, n) is cmd
