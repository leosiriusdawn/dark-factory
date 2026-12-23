"""Read one escalation by id from a queue index built by ``sitting.inventory.index_queue``.

The one home of that lookup for the sitting and for ``scripts/member-chain-sweep.py``
(task 6770). It lives beside, not in, ``sitting/inventory.py`` only because that
module was outside task 6770's file set; folding it in is a pure move.
"""
from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import _checkout as _checkout
from escalation.models import Escalation
from sitting.inventory import read_escalation


def read_indexed(index: Mapping[str, Path], esc_id: str) -> Escalation | None:
    """The record *esc_id* names in *index*; None when it is unindexed, vanished or unreadable."""
    path = index.get(esc_id)
    return read_escalation(path)[0] if path is not None else None
