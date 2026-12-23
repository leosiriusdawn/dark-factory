"""Builders for tests that drive a scanner over a SYNTHETIC source corpus.

Shared by ``test_config_default_scan.py`` (the ``_config_default_scan``
detectors' unit tests) and ``test_code_default_hatch_guard.py`` (the sweep
ratchets' report tests), which both write small test modules to ``tmp_path``
and then locate a line in them by content rather than by a counted number.
Imports only the stdlib.
"""
from __future__ import annotations

from collections.abc import Callable
from pathlib import Path


def write_source(tmp_path: Path, name: str, body: str) -> Path:
    """Write a synthetic test source to *tmp_path* and return its path."""
    p = tmp_path / name
    p.write_text(body)
    return p


def first_line_where(source: str, predicate: Callable[[str], bool]) -> int:
    """1-indexed number of the first line of *source* that *predicate* accepts."""
    return next(
        lineno for lineno, line in enumerate(source.splitlines(), start=1)
        if predicate(line)
    )
