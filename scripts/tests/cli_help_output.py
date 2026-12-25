"""Capture a script CLI's ``--help`` text in-process, unwrapped and uncoloured.

The rendered exit table is asserted as a VERBATIM substring of the help
output, which takes three environment settings:

* ``COLUMNS=100000`` stops argparse's HelpFormatter wrapping the epilog (and
  hyphen-breaking a word such as ``dark-factory`` across lines).
* ``NO_COLOR=1`` stops 3.14 argparse colouring it.
* ``PYTHON_COLORS`` is cleared, because 3.14's ``_colorize`` reads it BEFORE
  ``NO_COLOR``: an inherited ``PYTHON_COLORS=1`` would colour the help anyway.

A plain module rather than a fixture, so a caller passes the ``main`` it is
testing and reads the result as a value.
"""
from __future__ import annotations

from collections.abc import Callable

import pytest


def help_output(
    main: Callable[[list[str]], object],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> str:
    """Return what ``main(['--help'])`` prints, asserting it exits 0."""
    monkeypatch.setenv("COLUMNS", "100000")
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.delenv("PYTHON_COLORS", raising=False)
    with pytest.raises(SystemExit) as excinfo:
        main(["--help"])
    assert excinfo.value.code == 0
    return capsys.readouterr().out
