"""The env that turns on the agent pytest recorder, and its inverse.

An agent spawned with :func:`with_agent_pytest_recording` loads the recorder
plugin in every pytest session it runs, and the recorder writes into the
directory named by ``RECORD_DIR_ENV``. Two ``PYTHONPATH`` entries carry it, and
they travel together: the record dir, holding the dist-info that
:func:`write_recorder_dist_info` writes there, whose pytest11 entry point
pytest's autoload finds; and ``RECORDER_DIR``, holding the plugin module that
entry point names. :func:`without_agent_pytest_recording` removes exactly what
was added.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Mapping
from pathlib import Path

RECORD_DIR_ENV = 'DF_AGENT_PYTEST_RECORD_DIR'
RECORDER_DIR = Path(__file__).parent / '_pytest_agent_recorder'
_RECORDER_MODULE = '_df_agent_pytest_recorder'

_DIST_INFO = 'df_agent_pytest_recorder-1.dist-info'
_METADATA = 'Metadata-Version: 2.1\nName: df-agent-pytest-recorder\nVersion: 1\n'
_ENTRY_POINTS = f'[pytest11]\ndf_agent_pytest_recorder = {_RECORDER_MODULE}\n'


def write_recorder_dist_info(record_dir: Path) -> None:
    """Write the recorder's dist-info into *record_dir*; an ``OSError`` propagates."""
    dist_info = record_dir / _DIST_INFO
    dist_info.mkdir(exist_ok=True)
    (dist_info / 'METADATA').write_text(_METADATA, encoding='utf-8')
    (dist_info / 'entry_points.txt').write_text(_ENTRY_POINTS, encoding='utf-8')


def remove_recorder_dist_info(record_dir: Path) -> None:
    """Undo :func:`write_recorder_dist_info`, whatever part of it ran; an ``OSError`` other than absence propagates."""
    dist_info = record_dir / _DIST_INFO
    (dist_info / 'METADATA').unlink(missing_ok=True)
    (dist_info / 'entry_points.txt').unlink(missing_ok=True)
    with contextlib.suppress(FileNotFoundError):
        dist_info.rmdir()


def with_agent_pytest_recording(env: Mapping[str, str], record_dir: Path) -> dict[str, str]:
    recorded = dict(env)
    recorded[RECORD_DIR_ENV] = str(record_dir)
    entries = _pythonpath_entries(env)
    for entry in (str(record_dir), str(RECORDER_DIR)):
        if entry not in entries:
            entries.append(entry)
    recorded['PYTHONPATH'] = os.pathsep.join(entries)
    return recorded


def without_agent_pytest_recording(env: Mapping[str, str]) -> dict[str, str]:
    restored = dict(env)
    record_dir = restored.pop(RECORD_DIR_ENV, None)
    dropped = {str(RECORDER_DIR), record_dir}
    entries = _pythonpath_entries(env)
    kept = [entry for entry in entries if entry not in dropped]
    if kept == entries:
        return restored
    if kept:
        restored['PYTHONPATH'] = os.pathsep.join(kept)
    else:
        del restored['PYTHONPATH']
    return restored


def _pythonpath_entries(env: Mapping[str, str]) -> list[str]:
    pythonpath = env.get('PYTHONPATH')
    return pythonpath.split(os.pathsep) if pythonpath else []
