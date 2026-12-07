import asyncio
import time
from unittest.mock import patch

import pytest
from test_coalesce_integration_gate import TestScenario3 as _S3
from test_merge_queue_coalesce import coalesce_config as coalesce_config
from test_merge_queue_coalesce import git_config as git_config
from test_merge_queue_coalesce import git_ops as git_ops
from test_merge_queue_coalesce import git_repo as git_repo

from orchestrator.merge_lane.worker import SpeculativeMergeWorker

WATCH_S = 40


async def _watchdog(main_task, out):
    await asyncio.sleep(WATCH_S)
    print(f'=== HANG after {WATCH_S}s ===', file=out)
    for t in asyncio.all_tasks():
        print(f'--- task {t.get_name()} {t!r}'[:300], file=out)
        c = t.get_coro()
        while c is not None:
            fr = getattr(c, 'cr_frame', None) or getattr(c, 'gi_frame', None)
            if fr is not None:
                print(f'    {fr.f_code.co_filename}:{fr.f_lineno} {fr.f_code.co_name}', file=out)
            c = getattr(c, 'cr_await', None) or getattr(c, 'gi_yieldfrom', None)
    out.flush()
    main_task.cancel()


@pytest.mark.asyncio
@pytest.mark.timeout(120)
@pytest.mark.parametrize('window', [0.05])
async def test_short_shutdown_window(window, git_ops, coalesce_config, tmp_path):
    out = open(f'/tmp/12177/win-{window}-{time.time_ns()}.log', 'w')
    real_init = SpeculativeMergeWorker.__init__
    _made = []

    def _init(self, *a, **kw):
        real_init(self, *a, **kw)
        self._shutdown_timeout = window
        _made.append(self)

    me = asyncio.current_task()
    wd = asyncio.create_task(_watchdog(me, out))
    t0 = time.monotonic()
    try:
        with patch.object(SpeculativeMergeWorker, '__init__', _init):
            await _S3().test_confidence_gate_excludes_blocked_member(
                git_ops, coalesce_config, tmp_path)
    except AssertionError:
        w = _made[0]
        print('SNAP', w.snapshot()['entries'], file=out)
        print('PARK', w._intake.has_pending_redispatch, 'INFLIGHT', list(w._inflight), file=out)
        print('VQ', w._verifier_queue.qsize(), 'Q', w._queue.qsize(), file=out)
        raise
    finally:
        wd.cancel()
        print(f'elapsed {time.monotonic()-t0:.1f}s', file=out)
        out.close()
