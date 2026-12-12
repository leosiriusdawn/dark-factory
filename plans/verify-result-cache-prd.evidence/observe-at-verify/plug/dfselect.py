"""SCRATCH (observe pilot): keep only the tests whose node id (relative to pytest's
rootdir) is a line of the file DF_SELECT_FILE; collection itself is unchanged."""
from __future__ import annotations

import os

import pytest


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(session, config, items):
    with open(os.environ['DF_SELECT_FILE'], encoding='utf-8') as stream:
        wanted = {line.rstrip('\n') for line in stream if line.strip()}
    kept = [item for item in items if item.nodeid in wanted]
    dropped = [item for item in items if item.nodeid not in wanted]
    if dropped:
        config.hook.pytest_deselected(items=dropped)
        items[:] = kept
