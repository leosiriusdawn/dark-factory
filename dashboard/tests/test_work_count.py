"""The bytecode counter scaling tests measure work with: what it counts, what it refuses, what it leaves as found.

Exact counts are compared only after a discarded first run: another sys.monitoring
tool, such as coverage's sysmon core, can make a code object's first run count
differently from later ones.
"""

import gc
import sys
import threading

import pytest
from _work_count import instructions_to_run, per_item_growth

_monitoring = sys.monitoring  # pyright: ignore[reportAttributeAccessIssue]  # sys.monitoring is 3.12+  # debt: task 13042
_TOOL_IDS = range(6)


def test_a_linear_workload_scores_one() -> None:
    growth = per_item_growth(lambda n: instructions_to_run(lambda: sum(i for i in range(n))), 100)

    assert growth == pytest.approx(1.0, abs=0.05)


def test_a_quadratic_workload_scores_near_two() -> None:
    growth = per_item_growth(
        lambda n: instructions_to_run(lambda: sum(i * j for i in range(n) for j in range(n))), 30
    )

    assert growth > 1.8


def test_the_same_work_counts_the_same() -> None:
    def work() -> int:
        return sum(i for i in range(500))

    instructions_to_run(work)

    assert instructions_to_run(work) == instructions_to_run(work)


def _instructions_while_another_thread_runs(iterations: int) -> int:
    gate = threading.Lock()
    gate.acquire()

    def spin() -> None:
        with gate:
            pass
        for _ in range(iterations):
            pass

    thread = threading.Thread(target=spin)
    thread.start()
    return instructions_to_run(lambda: (gate.release(), thread.join()))


def test_another_threads_instructions_are_not_counted() -> None:
    _instructions_while_another_thread_runs(10)

    assert _instructions_while_another_thread_runs(10) == _instructions_while_another_thread_runs(
        200_000
    )


def test_work_with_no_per_item_cost_is_refused() -> None:
    def idle() -> None:
        return None

    instructions_to_run(idle)
    idle_count = instructions_to_run(idle)

    with pytest.raises(ValueError) as refused:
        per_item_growth(lambda n: instructions_to_run(idle), 10)

    assert f'work(10) = {idle_count}' in str(refused.value)
    assert f'work(20) = {idle_count}' in str(refused.value)


def _interpreter_state() -> tuple[list[str | None], list[int], bool]:
    return (
        [_monitoring.get_tool(tool) for tool in _TOOL_IDS],
        [_monitoring.get_events(tool) for tool in _TOOL_IDS],
        gc.isenabled(),
    )


def _fail() -> None:
    raise RuntimeError('fn failed')


@pytest.mark.parametrize('gc_enabled', [True, False])
def test_the_interpreter_is_left_as_found(gc_enabled: bool) -> None:
    was_enabled = gc.isenabled()
    if not gc_enabled:
        gc.disable()
    try:
        before = _interpreter_state()

        instructions_to_run(lambda: None)
        after_return = _interpreter_state()
        with pytest.raises(RuntimeError, match='fn failed'):
            instructions_to_run(_fail)
        after_raise = _interpreter_state()
    finally:
        if was_enabled:
            gc.enable()

    assert after_return == before
    assert after_raise == before
