"""The thread-CPU instrument in _fm_thread_cpu charges the calling thread's CPU work, and nothing else."""

import threading
import time

import pytest
from _fm_thread_cpu import median_thread_cpu_ms

pytestmark = pytest.mark.medium

_CHARGED_THRESHOLD_MS = 50


def _burn_60ms_of_thread_cpu() -> None:
    started = time.thread_time()
    while time.thread_time() - started < 0.06:
        pass


class TestMedianThreadCpuMs:
    @pytest.mark.timing(reason='the sleep is the off-CPU time the instrument must not charge')
    def test_time_spent_off_cpu_is_not_charged(self):
        median_ms = median_thread_cpu_ms(lambda: time.sleep(0.06), warmup=0, samples=3)
        assert median_ms < _CHARGED_THRESHOLD_MS, (
            f'A 60ms sleep was charged {median_ms:.3f}ms; off-CPU time must not be charged'
        )

    def test_cpu_work_on_other_threads_is_not_charged(self):
        def wait_for_another_thread_to_burn_60ms():
            worker = threading.Thread(target=_burn_60ms_of_thread_cpu)
            worker.start()
            worker.join()

        median_ms = median_thread_cpu_ms(
            wait_for_another_thread_to_burn_60ms, warmup=0, samples=3,
        )
        assert median_ms < _CHARGED_THRESHOLD_MS, (
            f'60ms of CPU work on another thread was charged {median_ms:.3f}ms; '
            f'other threads in the worker must not be charged'
        )

    def test_cpu_work_is_charged(self):
        median_ms = median_thread_cpu_ms(_burn_60ms_of_thread_cpu, warmup=0, samples=3)
        assert median_ms >= _CHARGED_THRESHOLD_MS, (
            f'60ms of CPU work was charged only {median_ms:.3f}ms; CPU work must be charged'
        )
