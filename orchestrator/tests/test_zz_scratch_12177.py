import asyncio
import logging
import sys
import time

import pytest
from test_coalesce_integration_gate import TestScenario3
from test_merge_queue_coalesce import coalesce_config as coalesce_config
from test_merge_queue_coalesce import git_config as git_config
from test_merge_queue_coalesce import git_ops as git_ops
from test_merge_queue_coalesce import git_repo as git_repo

WATCH_S = 100


async def _watchdog(main_task, out):
    await asyncio.sleep(WATCH_S)
    print(f'=== HANG after {WATCH_S}s ===', file=out)
    for t in asyncio.all_tasks():
        print(f'--- task {t.get_name()} {t!r}'[:400], file=out)
        t.print_stack(file=out, limit=40)
    out.flush()
    main_task.cancel()


@pytest.mark.asyncio
@pytest.mark.timeout(240)
@pytest.mark.parametrize('i', range(int(__import__('os').environ.get('N12177', '8'))))
async def test_rep(i, git_ops, coalesce_config, tmp_path, caplog):
    caplog.set_level(logging.INFO)
    out = open(f'/tmp/12177/rep-{i}-{time.time_ns()}.log', 'w')
    me = asyncio.current_task()
    wd = asyncio.create_task(_watchdog(me, out))
    t0 = time.monotonic()
    try:
        await TestScenario3().test_confidence_gate_excludes_blocked_member(
            git_ops, coalesce_config, tmp_path)
    finally:
        wd.cancel()
        print(f'elapsed {time.monotonic()-t0:.1f}s', file=out)
        for r in caplog.records:
            print(f'{r.created:.3f} {r.levelname} {r.name}: {r.getMessage()}'[:600], file=out)
        out.close()
