"""The pytest plugin that records an agent's own pytest sessions in its task worktree.

It loads through the pytest11 entry point of the dist-info directory beside it,
when that directory is on ``PYTHONPATH`` (``shared.agent_pytest_recording``),
and imports the standard library and pytest only.
"""

from __future__ import annotations


def pytest_configure(config: object) -> None:
    del config
