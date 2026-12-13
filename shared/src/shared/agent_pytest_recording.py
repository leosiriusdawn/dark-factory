"""The env that turns on the agent pytest recorder, and its inverse.

An agent spawned with :func:`with_agent_pytest_recording` loads the recorder
plugin in ``RECORDER_DIR`` in every pytest session it runs, and the recorder
writes into the directory named by ``RECORD_DIR_ENV``.
:func:`without_agent_pytest_recording` removes exactly what it added.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path

RECORD_DIR_ENV = 'DF_AGENT_PYTEST_RECORD_DIR'
RECORDER_DIR = Path(__file__).parent / '_pytest_agent_recorder'


def with_agent_pytest_recording(env: Mapping[str, str], record_dir: Path) -> dict[str, str]:
    recorded = dict(env)
    recorded[RECORD_DIR_ENV] = str(record_dir)
    entries = _pythonpath_entries(env)
    if str(RECORDER_DIR) not in entries:
        entries.append(str(RECORDER_DIR))
    recorded['PYTHONPATH'] = os.pathsep.join(entries)
    return recorded


def without_agent_pytest_recording(env: Mapping[str, str]) -> dict[str, str]:
    restored = dict(env)
    restored.pop(RECORD_DIR_ENV, None)
    entries = _pythonpath_entries(env)
    if str(RECORDER_DIR) not in entries:
        return restored
    entries = [entry for entry in entries if entry != str(RECORDER_DIR)]
    if entries:
        restored['PYTHONPATH'] = os.pathsep.join(entries)
    else:
        del restored['PYTHONPATH']
    return restored


def _pythonpath_entries(env: Mapping[str, str]) -> list[str]:
    pythonpath = env.get('PYTHONPATH')
    return pythonpath.split(os.pathsep) if pythonpath else []
