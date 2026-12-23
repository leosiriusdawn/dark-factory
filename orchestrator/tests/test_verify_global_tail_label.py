"""The global-tail verification mode line says what scope the verify knew.

Reify's layout reaches the global tail with its task files in hand: it has
no module configs, its Rust-only diffs get no Python fallback, and its
``./scripts/verify.sh`` carries no ``--workspace`` for the cargo rewrite. The
mode line must not claim "no scope info" then (task 14086, salvaged from
task 7295). Both readings keep the ``Verification mode: global`` prefix that
journal censuses grep for.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.verify import run_scoped_verification

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


def _config(project_root: Path) -> OrchestratorConfig:
    """A global command shaped like reify's: nothing the cargo rewrite can scope."""
    return OrchestratorConfig(
        project_root=project_root, test_command='true',
        lint_command='', type_check_command='',
        verify_cold_preprovision_command='',
    )


def _mode_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.name == 'orchestrator.verify'
        and record.getMessage().startswith('Verification mode:')
    ]


async def test_known_but_unscopable_task_files_are_named_in_the_global_mode_line(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    source = tmp_path / 'crates' / 'a' / 'src' / 'lib.rs'
    source.parent.mkdir(parents=True)
    source.write_text('pub fn a() {}\n')
    caplog.set_level(logging.INFO, logger='orchestrator.verify')

    result = await run_scoped_verification(
        tmp_path, _config(tmp_path), [], ['crates/a/src/lib.rs'], role='task',
    )

    assert result.passed, result.summary
    [line] = _mode_lines(caplog)
    assert line.startswith('Verification mode: global'), line
    assert '1 task file' in line, line
    assert 'no scope info' not in line, line


async def test_absent_task_files_still_read_no_scope_info(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    """*tmp_path* is no git repo, so no task files can be derived either."""
    caplog.set_level(logging.INFO, logger='orchestrator.verify')

    result = await run_scoped_verification(tmp_path, _config(tmp_path), [], None, role='task')

    assert result.passed, result.summary
    assert _mode_lines(caplog) == ['Verification mode: global (no scope info)']
