import asyncio

import pytest
from test_merge_queue_concurrent_verify import config as config
from test_merge_queue_concurrent_verify import git_config as git_config
from test_merge_queue_concurrent_verify import git_ops as git_ops
from test_merge_queue_concurrent_verify import git_repo as git_repo
from test_merge_queue_dispatch_fill_redispatch import _running_lane
from test_merge_queue_restart_hook import _GatedAdvanceGitOps


@pytest.mark.asyncio
@pytest.mark.parametrize('i', range(6))
async def test_outlast(i, git_ops, config):
    advance_gate = asyncio.Event()
    gated = _GatedAdvanceGitOps(git_ops, advance_gate)
    async with _running_lane(gated, config) as lane:
        try:
            lane.worker._shutdown_timeout = 0.0
            head = await lane.enqueue('outlast-head')
            lane.local_gate.set()
            lane.remote_gate.set()
            await lane.settle(
                lambda: lane.states().get('outlast-head') == 'finalizing',
                expected='head finalizing at the gated advance', why='verify passed')
            await lane.worker.stop()
            advance_gate.set()
            try:
                await asyncio.wait_for(asyncio.shield(lane.run_task), timeout=5.0)
            except TimeoutError:
                for t in asyncio.all_tasks():
                    print('--- task', t.get_name(), repr(t)[:200])
                    c = t.get_coro()
                    while c is not None:
                        fr = getattr(c, 'cr_frame', None) or getattr(c, 'gi_frame', None)
                        if fr is not None:
                            print(f'    {fr.f_code.co_filename}:{fr.f_lineno} {fr.f_code.co_name}')
                        c = getattr(c, 'cr_await', None) or getattr(c, 'gi_yieldfrom', None)
                pytest.fail('run() never returned after stop(): verifier loop stranded')
            assert head.result.done()
            print('OUTCOME', head.result.result())
        finally:
            advance_gate.set()

from test_merge_queue_rebased_landing_dead_base import _land_foreign_commit


@pytest.mark.asyncio
@pytest.mark.parametrize('j', range(4))
async def test_park_after_stop(j, git_ops, config):
    advance_gate = asyncio.Event()
    gated = _GatedAdvanceGitOps(git_ops, advance_gate)
    async with _running_lane(gated, config) as lane:
        try:
            lane.worker._shutdown_timeout = 0.0
            head = await lane.enqueue('park-head')
            lane.local_gate.set()
            lane.remote_gate.set()
            await lane.settle(
                lambda: lane.states().get('park-head') == 'finalizing',
                expected='head finalizing at the gated advance', why='verify passed')
            await _land_foreign_commit(git_ops.project_root)
            await lane.worker.stop()
            advance_gate.set()
            try:
                await asyncio.wait_for(asyncio.shield(lane.run_task), timeout=10.0)
            except TimeoutError:
                pytest.fail('run() never returned after stop()')
            print('STATES', lane.states(), 'DONE', head.result.done())
            assert head.result.done(), f'head stranded: {lane.states()}'
            print('OUTCOME', head.result.result())
        finally:
            advance_gate.set()
