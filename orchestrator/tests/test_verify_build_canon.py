"""run_verification starts each leg through the tree's build primitive when build_canon.root is set (task 10785, PRD C8).

Drives the real ``orchestrator.verify.run_verification`` over real bash legs and a
recording stub primitive (``_canon_stub``).
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest
from _canon_stub import canon_calls, write_canon_stub
from _verify_leg_scripts import orchestrator_config, verify, write_leg

from orchestrator.build_canon_config import BuildCanonConfig
from orchestrator.config import GitConfig, ModuleConfig
from orchestrator.verify import run_verification

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

CANON = '/opt/reify-canon/ws'
LEG_BODY = (
    'touch leg_ran\n'
    'if [ -f target/.reify-build-root ]; then echo yes > stamp_seen; else echo no > stamp_seen; fi\n'
)


def _overrides(root: str) -> dict[str, Any]:
    return {
        'build_canon': BuildCanonConfig(root=root),
        'git': GitConfig(reap_build_artifact_dirs=['target']),
    }


def _own_worktree(tmp_path: Path) -> Path:
    """A worktree below a directory the test owns, so what a reap leaves beside it is visible."""
    worktree = tmp_path / 'wt'
    worktree.mkdir()
    return worktree


def _stamp_target(worktree: Path) -> Path:
    target = worktree / 'target'
    target.mkdir()
    (target / '.reify-build-root').write_text(CANON)
    return target


@pytest.mark.asyncio
async def test_root_and_primitive_start_the_test_leg_through_it(tmp_path: Path) -> None:
    write_canon_stub(tmp_path)
    write_leg(tmp_path, 'test_leg.sh', LEG_BODY)
    result = await verify(tmp_path, **_overrides(CANON))
    assert result.passed, result.summary
    assert canon_calls(tmp_path) == [['exec', '--', '/bin/bash', '-c', 'bash ./test_leg.sh']]
    assert (tmp_path / 'leg_ran').exists()


@pytest.mark.asyncio
async def test_every_leg_goes_through_the_primitive(tmp_path: Path) -> None:
    write_canon_stub(tmp_path)
    write_leg(tmp_path, 'test_leg.sh', LEG_BODY)
    write_leg(tmp_path, 'lint_leg.sh', 'exit 0\n')
    write_leg(tmp_path, 'type_leg.sh', 'exit 0\n')
    result = await verify(tmp_path, lint=True, type_check=True, **_overrides(CANON))
    assert result.passed, result.summary
    calls = canon_calls(tmp_path)
    assert calls is not None
    assert sorted(call[-1] for call in calls) == [
        'bash ./lint_leg.sh', 'bash ./test_leg.sh', 'bash ./type_leg.sh',
    ]
    assert all(call[:4] == ['exec', '--', '/bin/bash', '-c'] for call in calls)


@pytest.mark.asyncio
async def test_each_segment_of_a_chained_test_leg_goes_through_the_primitive(tmp_path: Path) -> None:
    write_canon_stub(tmp_path)
    for sub in ('a', 'b'):
        (tmp_path / sub).mkdir()
        write_leg(tmp_path / sub, 't.sh', f'touch {tmp_path / sub}_ran\n')
    config = orchestrator_config(tmp_path, **_overrides(CANON))
    module = ModuleConfig(
        prefix='__fallback__',
        test_command='cd a && bash ./t.sh && cd ../b && bash ./t.sh',
    )
    result = await run_verification(
        tmp_path, config, module, allow_cold_cache=False, max_retries=0, role='task',
        segment_chained_test=True,
    )
    assert result.passed, result.summary
    assert canon_calls(tmp_path) == [
        ['exec', '--', '/bin/bash', '-c', 'bash ./t.sh'],
        ['exec', '--', '/bin/bash', '-c', 'bash ./t.sh'],
    ]
    assert (tmp_path / 'a_ran').exists()
    assert (tmp_path / 'b_ran').exists()


@pytest.mark.asyncio
async def test_root_without_primitive_reaps_the_stamped_dir_before_the_leg(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    wt = _own_worktree(tmp_path)
    target = _stamp_target(wt)
    write_leg(wt, 'test_leg.sh', LEG_BODY)
    caplog.set_level(logging.WARNING, logger='orchestrator.build_canon')
    result = await verify(wt, **_overrides(CANON))
    assert result.passed, result.summary
    assert canon_calls(wt) is None
    assert (wt / 'stamp_seen').read_text().strip() == 'no'
    assert list(tmp_path.iterdir()) == [wt]
    assert any(
        r.name == 'orchestrator.build_canon' and str(target) in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.asyncio
async def test_unset_root_ignores_the_primitive_and_reaps_the_stamped_dir(tmp_path: Path) -> None:
    wt = _own_worktree(tmp_path)
    write_canon_stub(wt)
    _stamp_target(wt)
    write_leg(wt, 'test_leg.sh', LEG_BODY)
    result = await verify(wt, **_overrides(''))
    assert result.passed, result.summary
    assert canon_calls(wt) is None
    assert (wt / 'stamp_seen').read_text().strip() == 'no'
    assert list(tmp_path.iterdir()) == [wt]


@pytest.mark.asyncio
async def test_unset_root_leaves_an_unstamped_dir_alone(tmp_path: Path) -> None:
    (tmp_path / 'target' / 'debug').mkdir(parents=True)
    write_leg(tmp_path, 'test_leg.sh', LEG_BODY)
    result = await verify(tmp_path, **_overrides(''))
    assert result.passed, result.summary
    assert canon_calls(tmp_path) is None
    assert (tmp_path / 'target' / 'debug').is_dir()
    assert (tmp_path / 'leg_ran').exists()
