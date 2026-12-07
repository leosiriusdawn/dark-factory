"""Fake OS sandbox availability for every suite that resolves a sandbox backend.

The shared, orchestrator and fused-memory suites all drive resolution by
patching the public probes at their home modules. ``shared.tests`` is not
importable from the other suites, so which names those are lives here once.
Stdlib-only at runtime: ``pytest`` is imported for type checking alone.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from shared.sandbox import bwrap, landlock

if TYPE_CHECKING:
    import pytest


def fake_sandbox_probes(monkeypatch: pytest.MonkeyPatch, *, landlock_ok: bool, bwrap_ok: bool) -> None:
    """Make the landlock and bwrap availability probes answer ``landlock_ok`` and ``bwrap_ok``."""
    monkeypatch.setattr(landlock, 'is_landlock_available', lambda: landlock_ok)
    monkeypatch.setattr(bwrap, 'is_bwrap_available', lambda: bwrap_ok)


def forbid_sandbox_probes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make either availability probe fail the test if it runs."""
    monkeypatch.setattr(landlock, 'is_landlock_available', _forbidden_probe)
    monkeypatch.setattr(bwrap, 'is_bwrap_available', _forbidden_probe)


def _forbidden_probe() -> bool:
    raise AssertionError('an availability probe ran')
