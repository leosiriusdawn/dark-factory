"""The cancel_reason suites' shared fixture and read helper over _fm_cancel_children_stack.

test_cancel_reason_gate.py (task 8264) and test_cancel_reason_write_authority.py (task 14074)
build the same real stack and read a task's stored metadata the same way. Import the fixture as
``from _fm_cancel_reason_stack import build_stack as build_stack`` so pytest registers it in the
importing module.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest_asyncio
from _fm_cancel_children_stack import Stack, StackBuilder, StackFactory


@pytest_asyncio.fixture
async def build_stack(tmp_path: Path) -> AsyncIterator[StackBuilder]:
    """StackFactory.build; every stack built is closed at teardown."""
    factory = StackFactory(tmp_path)
    try:
        yield factory.build
    finally:
        await factory.close()


async def stored_metadata(stack: Stack, task_id: str) -> dict[str, Any]:
    """The task's stored metadata blob, ``{}`` when it has none."""
    return (await stack.read(task_id)).get('metadata') or {}
