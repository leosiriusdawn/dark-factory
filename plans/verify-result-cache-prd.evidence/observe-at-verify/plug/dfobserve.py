"""SCRATCH (<scratch-name> observe pilot): per test, the first-party code objects
that started (or resumed) executing, recorded with sys.monitoring (PEP 669).

Load with ``-p dfobserve`` and PYTHONPATH=<this folder>. Environment:
  DF_OBSERVE_ROOT  repository root; code under it and outside <root>/.venv is first-party
  DF_OBSERVE_OUT   folder for one JSON file per process, written at session end
  DF_OBSERVE_RESUME  '0' to leave PY_RESUME unregistered (default: registered)

Each code location reports once and is then DISABLEd; restart_events() at each
test's start re-arms every location, so a function run in test 1 and again in
test 2 is reported in both. Everything before the first test (plugin import,
conftests, collection) goes to the set ``<before>``; everything after the last
test's protocol to ``<after>``.
"""
from __future__ import annotations

import json
import os
import sys

import pytest

_ROOT = os.path.realpath(os.environ['DF_OBSERVE_ROOT']) + os.sep
_VENV = _ROOT + '.venv' + os.sep
_OUT = os.environ['DF_OBSERVE_OUT']
_MON = sys.monitoring
_DISABLE = _MON.DISABLE
_TOOL = next(tool for tool in (3, 4) if _MON.get_tool(tool) is None)

_before: set[tuple[str, str, int]] = set()
_sets: dict[str, set[tuple[str, str, int]]] = {'<before>': _before}
_current = _before


def _on_start(code, offset):
    filename = code.co_filename
    if filename.startswith(_ROOT) and not filename.startswith(_VENV):
        _current.add((filename, code.co_qualname, code.co_firstlineno))
    return _DISABLE


def _on_throw(code, offset, exception):
    _on_start(code, offset)  # a non-local event cannot be DISABLEd, so it reports on every throw


_events = _MON.events.PY_START
_MON.use_tool_id(_TOOL, 'df-observe')
_MON.register_callback(_TOOL, _MON.events.PY_START, _on_start)
if os.environ.get('DF_OBSERVE_RESUME', '1') != '0':
    _MON.register_callback(_TOOL, _MON.events.PY_RESUME, _on_start)
    _events |= _MON.events.PY_RESUME
if os.environ.get('DF_OBSERVE_THROW', '0') == '1':  # added after the cost runs: a generator or coroutine thrown into
    _MON.register_callback(_TOOL, _MON.events.PY_THROW, _on_throw)
    _events |= _MON.events.PY_THROW
_MON.set_events(_TOOL, _events)


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_protocol(item, nextitem):
    global _current
    _current = _sets.setdefault(item.nodeid, set())
    _MON.restart_events()
    return (yield)


def pytest_sessionfinish(session):
    global _current
    _current = _sets.setdefault('<after>', set())


def pytest_unconfigure(config):
    _MON.set_events(_TOOL, 0)
    _MON.free_tool_id(_TOOL)
    functions: dict[tuple[str, str, int], int] = {}
    tests = {
        name: sorted(functions.setdefault(key, len(functions)) for key in found)
        for name, found in _sets.items()
    }
    table = [None] * len(functions)
    for (filename, qualname, line), index in functions.items():
        table[index] = [filename[len(_ROOT):], qualname, line]
    worker = os.environ.get('PYTEST_XDIST_WORKER', 'main')
    os.makedirs(_OUT, exist_ok=True)
    path = os.path.join(_OUT, f'functions-{worker}-{os.getpid()}.json')
    with open(path + '.tmp', 'w', encoding='utf-8') as stream:
        json.dump({'rootdir': str(config.rootpath), 'functions': table, 'tests': tests}, stream)
    os.replace(path + '.tmp', path)
