"""The orchestrator suite runs on its session's scratch temp choice: conftest arms ``df_pytest_scratch_temp``.

The assertions hold on any host: they pin that tmp_path, the temp dir and the
choice agree, not that the root is on tmpfs. A host that falls back to disk
still has a choice, carrying its reason.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest
from df_pytest_scratch_temp import scratch_temp_choice


def test_the_session_armed_a_scratch_temp_choice(request: pytest.FixtureRequest) -> None:
    """Controller-decided, or inherited by an xdist worker from its controller."""
    assert scratch_temp_choice(request.config) is not None


def test_tmp_path_lies_under_the_session_temp_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Undo df_pytest_isolation.py::private_tempdir: gettempdir() recomputes from the TMPDIR this plugin set.
    monkeypatch.setattr(tempfile, 'tempdir', None)

    assert tmp_path.resolve().is_relative_to(Path(tempfile.gettempdir()).resolve())


def test_a_root_holds_tmp_path_and_the_temp_dir_and_no_root_has_a_reason(
    request: pytest.FixtureRequest, tmp_path: Path,
) -> None:
    choice = scratch_temp_choice(request.config)
    assert choice is not None
    if choice.root is None:
        assert choice.fallback is not None, choice
        return
    assert tmp_path.is_relative_to(choice.root)
    assert Path(tempfile.gettempdir()).resolve().is_relative_to(choice.root)
    assert Path(os.environ['TMPDIR']).resolve().is_relative_to(choice.root)
