"""Tests for orchestrator.verify_exclusion: which left-out test files a module's
own pytest command leaves out, and how they fit one argument (task 12428).
"""

from __future__ import annotations

import pytest

from orchestrator.verify_cmd import parse_config_command, render, with_ignored

pytestmark = pytest.mark.medium

_MODULE = 'uv run --directory orchestrator pytest tests/ --tb=short -q --timeout=300'
_SCRIPTS = (
    'uv run --project shared pytest tests/scripts/ scripts/tests/ --tb=short -q '
    '--timeout=300 --import-mode=importlib -n auto --dist loadgroup'
)


class TestExcludeMembership:
    def test_only_files_under_a_root_are_excluded(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(_MODULE)
        left_out = LeftOutFiles(left_out_seconds={
            'orchestrator/tests/test_b.py': 3.0,
            'escalation/tests/test_e.py': 2.0,
            'orchestrator/tests_old/test_z.py': 1.0,
        })

        result = exclude(cmd, ('orchestrator/tests',), left_out)

        assert result.excluded == ('orchestrator/tests/test_b.py',)
        assert result.trimmed == 0
        assert result.cmd == with_ignored(cmd, result.excluded)

    def test_excluded_is_sorted_and_repo_relative(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(_MODULE)
        left_out = LeftOutFiles(left_out_seconds={
            'orchestrator/tests/test_z.py': 1.0,
            'orchestrator/tests/sub/test_a.py': 5.0,
            'orchestrator/tests/test_m.py': 2.0,
        })

        result = exclude(cmd, ('orchestrator/tests',), left_out)

        assert result.excluded == (
            'orchestrator/tests/sub/test_a.py',
            'orchestrator/tests/test_m.py',
            'orchestrator/tests/test_z.py',
        )
        assert result.cmd == with_ignored(cmd, result.excluded)

    def test_files_under_either_root_are_excluded(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(_SCRIPTS)
        left_out = LeftOutFiles(left_out_seconds={
            'tests/scripts/test_x.py': 1.0,
            'scripts/tests/test_y.py': 1.0,
            'tests/repo_guards/test_g.py': 1.0,
        })

        result = exclude(cmd, ('tests/scripts', 'scripts/tests'), left_out)

        assert result.excluded == ('scripts/tests/test_y.py', 'tests/scripts/test_x.py')
        assert result.cmd == with_ignored(cmd, result.excluded)

    def test_nothing_belonging_returns_cmd_unchanged(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(_MODULE)
        left_out = LeftOutFiles(left_out_seconds={'escalation/tests/test_e.py': 2.0})

        result = exclude(cmd, ('orchestrator/tests',), left_out)

        assert result.cmd == cmd
        assert result.excluded == ()
        assert result.trimmed == 0

    @pytest.mark.parametrize('raw', [
        'cd shared && uv run pytest tests/ --tb=short -q && '
        'cd ../escalation && uv run pytest tests/ -q',
        'mypy src/',
    ])
    def test_unstructured_command_excludes_nothing(self, raw):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(raw)
        left_out = LeftOutFiles(left_out_seconds={'shared/tests/test_s.py': 2.0})

        result = exclude(cmd, ('shared/tests',), left_out)

        assert result.cmd == cmd
        assert result.excluded == ()


class TestExcludeTrimming:
    """A list that would not fit one argument drops its cheapest files first."""

    @staticmethod
    def _overflowing() -> dict[str, float]:
        stem = 'test_' + 'a_very_long_scheduled_test_file_name_' * 2
        return {
            f'orchestrator/tests/area_{i % 40:02d}/{stem}{i:05d}.py': float((i * 7919) % 4000)
            for i in range(4000)
        }

    def test_overflowing_list_is_trimmed_to_fit(self):
        from orchestrator.verify_exclusion import (
            COMMAND_HEADROOM_BYTES,
            MAX_COMMAND_BYTES,
            LeftOutFiles,
            exclude,
        )

        seconds = self._overflowing()
        cmd = parse_config_command(_MODULE)

        result = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=seconds))

        assert MAX_COMMAND_BYTES == 131_071
        assert len(render(result.cmd).encode()) <= MAX_COMMAND_BYTES - COMMAND_HEADROOM_BYTES
        assert result.trimmed > 0
        kept = set(result.excluded)
        dropped = set(seconds) - kept
        assert len(dropped) == result.trimmed
        assert max(seconds[p] for p in dropped) <= min(seconds[p] for p in kept)
        assert kept | dropped == set(seconds)
        assert list(result.excluded) == sorted(result.excluded)
        assert result.cmd == with_ignored(cmd, result.excluded)

    def test_ties_drop_by_path(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        seconds = dict.fromkeys(self._overflowing(), 1.0)
        cmd = parse_config_command(_MODULE)

        result = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=seconds))

        dropped = sorted(set(seconds) - set(result.excluded))
        assert result.trimmed > 0
        assert max(dropped) < min(result.excluded)

    def test_same_input_gives_same_result(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        seconds = self._overflowing()
        cmd = parse_config_command(_MODULE)

        first = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=seconds))
        second = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=dict(seconds)))

        assert first == second

    def test_fitting_list_trims_nothing(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        seconds = dict(list(self._overflowing().items())[:50])
        cmd = parse_config_command(_MODULE)

        result = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=seconds))

        assert result.trimmed == 0
        assert set(result.excluded) == set(seconds)
