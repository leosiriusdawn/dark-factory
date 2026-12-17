"""Count the bytecode instructions one thread executes: a measure of work that reads no clock."""

from __future__ import annotations

import gc
import sys
import threading
from collections.abc import Callable

_monitoring = sys.monitoring  # pyright: ignore[reportAttributeAccessIssue]  # sys.monitoring is 3.12+  # debt: task 13042
_INSTRUCTION = _monitoring.events.INSTRUCTION
_TOOL_IDS = range(6)


def _free_tool_id() -> int:
    for tool in _TOOL_IDS:
        if _monitoring.get_tool(tool) is None:
            return tool
    held = {tool: _monitoring.get_tool(tool) for tool in _TOOL_IDS}
    raise RuntimeError(f'every sys.monitoring tool id is held: {held}')


def instructions_to_run(fn: Callable[[], object]) -> int:
    """How many bytecode instructions the calling thread executes while running `fn`.

    Work done inside a C function counts as the one instruction that called it, so
    a quadratic built from C calls in a per-item loop (`list.index`, `in` on a list,
    `sorted`) does not register.
    """
    thread = threading.get_ident()
    count = 0

    def count_this_thread(code: object, offset: int) -> None:
        nonlocal count
        if threading.get_ident() == thread:
            count += 1

    tool = _free_tool_id()
    _monitoring.use_tool_id(tool, 'instruction-count')
    gc_was_enabled = gc.isenabled()
    try:
        gc.collect()
        gc.disable()
        _monitoring.register_callback(tool, _INSTRUCTION, count_this_thread)
        _monitoring.set_events(tool, _INSTRUCTION)
        fn()
    finally:
        _monitoring.set_events(tool, 0)
        _monitoring.register_callback(tool, _INSTRUCTION, None)
        _monitoring.free_tool_id(tool)
        if gc_was_enabled:
            gc.enable()
    return count


def per_item_growth(work: Callable[[int], int], n: int) -> float:
    """Marginal work per item from 2n to 4n over that from n to 2n.

    About 1.0 for work linear in n, approaching 2.0 for work quadratic in n.
    """
    work(n)
    at_n, at_2n, at_4n = work(n), work(2 * n), work(4 * n)
    small = (at_2n - at_n) / n
    if small <= 0:
        raise ValueError(
            f'work({n}) = {at_n} and work({2 * n}) = {at_2n} instructions: '
            'no per-item cost to measure growth against'
        )
    return ((at_4n - at_2n) / (2 * n)) / small
