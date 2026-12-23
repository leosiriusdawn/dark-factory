"""The hermetic ruff probe: which rule codes ruff reports for a source fed as if it lived at a path.

IMPORT ME, DO NOT COPY ME. A guard asking what ruff RESOLVES for a file at some
path calls :func:`resolved_rule_codes`; a copy would silently drop its
never-skip contract.

This module holds NO test functions of its own and imports no test file. It
resolves by bare name because tests/scripts/conftest.py puts this directory on
sys.path, as ``pytest_config_discovery.py``'s does.
"""
from __future__ import annotations

import json
import pathlib
import subprocess
import sys

REPO_ROOT = pathlib.Path(__file__).parents[2]


def resolved_rule_codes(source: str, stdin_filename: str) -> set[str]:
    """Return the rule codes ruff reports for *source* living at *stdin_filename*.

    Feeds *source* on stdin with ``--stdin-filename`` so ruff performs its real
    hierarchical config discovery for that repo-relative path without anything
    being written to disk.
    """
    proc = subprocess.run(
        [
            sys.executable,
            '-m',
            'ruff',
            'check',
            '--stdin-filename',
            stdin_filename,
            '--output-format',
            'json',
            '-',
        ],
        input=source,
        capture_output=True,
        text=True,
        cwd=REPO_ROOT,
        check=False,
    )
    try:
        payload = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:  # pragma: no cover - only on a broken env
        raise AssertionError(
            f'`{sys.executable} -m ruff check --stdin-filename {stdin_filename}` did not emit '
            f'parseable JSON (rc={proc.returncode}).\n'
            f'stdout: {proc.stdout!r}\nstderr: {proc.stderr!r}\n'
            'This guard deliberately FAILS rather than skipping when ruff is unavailable: '
            'a guard that skips itself away is the same vacuous-pass failure mode tasks '
            '3350 and 3445 exist to prevent.'
        ) from exc
    return {entry['code'] for entry in payload if entry.get('code')}
