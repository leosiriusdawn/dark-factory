"""A ``shared.locking.FILE_EXTENSIONS`` widening, simulated (task 3263).

``WIDENED_ENTRY`` is a plan entry the current allowlist classifies as a
directory, so ``shared.locking.strip_directory_locks`` omits it from a
``metadata.files`` record. ``widen_allowlist`` adds its extension, after which
the same entry is a file and a record written before the widening is stale.
"""

from __future__ import annotations

import pytest
import shared.locking
from shared.locking import is_file_path

WIDENED_EXTENSION = 'widened'
WIDENED_ENTRY = 'tests/infra/run-all-classification.widened'
WIDENED_MODULE = 'tests/infra'


def widen_allowlist(monkeypatch: pytest.MonkeyPatch) -> None:
    assert not is_file_path(WIDENED_ENTRY)
    monkeypatch.setattr(
        shared.locking, 'FILE_EXTENSIONS', shared.locking.FILE_EXTENSIONS | {WIDENED_EXTENSION},
    )
    assert is_file_path(WIDENED_ENTRY)
