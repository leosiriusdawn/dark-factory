"""Thread-CPU cost of a call, for tests that budget how much work a function does.

Lives outside conftest.py, imported by name, under the convention stated in
_fm_helpers' module docstring.
"""

import statistics
import time
from collections.abc import Callable


def median_thread_cpu_ms(call: Callable[[], object], *, warmup: int, samples: int) -> float:
    """Median CPU time, in ms, that ``call`` spends on the calling thread.

    Time spent waiting for a CPU on a loaded host is not charged to ``call``.
    """
    for _ in range(warmup):
        call()
    deltas_ms: list[float] = []
    for _ in range(samples):
        started = time.thread_time()
        call()
        deltas_ms.append((time.thread_time() - started) * 1000)
    return statistics.median(deltas_ms)
