"""An in-process stand-in for ``Harness.run``'s startup verify-scope reaper.

``orchestrator/src/orchestrator/harness.py::Harness._run_leftover_verify_scope_reaper_pass``
calls ``orchestrator/src/orchestrator/verify.py::reap_leftover_verify_scopes``,
which spawns a host ``systemctl --user list-units``. The fake replaces that
public function with one that returns an empty report, so the harness's own
pass still runs and no host tool is spawned.

Shared run-loop rigs call ``stub_verify_scope_reaper``; a test file that builds
its own Harness opts into the ``no_leftover_verify_scopes`` fixture. Imported
by bare module name, like ``_fake_systemctl``. A module using the fixture
re-exports it by redundant alias
(``from _fake_verify_scope_reaper import no_leftover_verify_scopes as
no_leftover_verify_scopes``): the import binding is what registers it with
pytest. A module rather than ``conftest.py`` because a conftest.py edit trips
verify.py's has_conftest and widens the merge-time verify to the whole
owning-package suite.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator import verify


async def _reap_nothing(
    project_root: Path, incarnation_start: verify.IncarnationStart,
) -> verify.VerifyScopeReapReport:
    return verify.VerifyScopeReapReport()


def stub_verify_scope_reaper(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(verify, 'reap_leftover_verify_scopes', _reap_nothing)


@pytest.fixture
def no_leftover_verify_scopes(monkeypatch: pytest.MonkeyPatch) -> None:
    stub_verify_scope_reaper(monkeypatch)
