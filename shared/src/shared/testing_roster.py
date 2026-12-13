"""Where a test of a usage-accounts roster default stands, for every suite that has one.

The shared, orchestrator and fused-memory suites each check that a roster default
is read from the dark-factory checkout the code runs from. ``shared.tests`` is not
importable from the other suites, so that setup lives here once.
Stdlib-only at runtime: ``pytest`` is imported for type checking alone.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from shared.project_layout import USAGE_ACCOUNTS_FILE_ENV

if TYPE_CHECKING:
    import pytest

__all__ = ['away_from_the_checkout']


def away_from_the_checkout(monkeypatch: pytest.MonkeyPatch, directory: Path) -> Path:
    """*directory* as the CWD and HOME, with USAGE_ACCOUNTS_FILE unset, so only the checkout anchor can find the roster."""
    monkeypatch.delenv(USAGE_ACCOUNTS_FILE_ENV, raising=False)
    monkeypatch.setenv('HOME', str(directory))
    monkeypatch.chdir(directory)
    return directory
