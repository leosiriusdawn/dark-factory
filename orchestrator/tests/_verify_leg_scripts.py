"""Builders that drive the real verify entry points over real bash leg scripts.

Each leg is a ``bash`` script written into the worktree; the builders run
``orchestrator.verify.run_verification`` (one module) or
``run_full_verification`` (one module per prefix) over them, with the
verify admission, cgroup scope and cold preprovision turned off.
"""

from __future__ import annotations

import json
import shlex
from pathlib import Path
from typing import Any, Literal

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify import VerifyResult, run_full_verification, run_verification
from orchestrator.verify_event_channel import VERIFY_EVENT_LOG_ENV

FIXTURES = Path(__file__).parent / 'fixtures' / 'reify_verify_event_channel'
SLOT_FATAL = shlex.quote(str(FIXTURES / 'slot_timeout-fatal.events.jsonl'))
POOL = shlex.quote(str(FIXTURES / 'run_all-pool.events.jsonl'))

Role = Literal['merge', 'task', 'background']


def write_leg(worktree: Path, name: str, body: str) -> None:
    (worktree / name).write_text('#!/usr/bin/env bash\n' + body)


def record_channel(side_file: str) -> str:
    """Leg lines writing the channel path, then its first line, to ``side_file``."""
    return (
        f'printf "%s\\n" "${{{VERIFY_EVENT_LOG_ENV}:-}}" > {side_file}\n'
        f'head -n1 "${{{VERIFY_EVENT_LOG_ENV}}}" >> {side_file} 2>/dev/null || true\n'
    )


def side_file(worktree: Path, name: str) -> tuple[str, dict[str, object] | None]:
    lines = (worktree / name).read_text().splitlines()
    first_record = json.loads(lines[1]) if len(lines) > 1 else None
    return lines[0], first_record


def orchestrator_config(
    worktree: Path, verify_env: dict[str, str] | None = None, **overrides: Any,
) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=worktree,
        verify_admission_enabled=False,
        verify_use_cgroup_scope=False,
        verify_cold_preprovision_command='',
        verify_env=verify_env or {},
        **overrides,
    )


async def verify(
    worktree: Path, *, lint: bool = False, type_check: bool = False, role: Role = 'task',
    is_merge_verify: bool = False, verify_env: dict[str, str] | None = None,
    **config_overrides: Any,
) -> VerifyResult:
    """One module whose test leg is ``test_leg.sh``, plus ``lint_leg.sh`` / ``type_leg.sh``."""
    config = orchestrator_config(worktree, verify_env, **config_overrides)
    module = ModuleConfig(
        prefix='__fallback__',
        test_command='bash ./test_leg.sh',
        lint_command='bash ./lint_leg.sh' if lint else None,
        type_check_command='bash ./type_leg.sh' if type_check else None,
    )
    return await run_verification(
        worktree, config, module, allow_cold_cache=False, max_retries=0, role=role,
        is_merge_verify=is_merge_verify,
    )


async def verify_modules(worktree: Path, legs: dict[str, str]) -> VerifyResult:
    for prefix, body in legs.items():
        (worktree / prefix).mkdir()
        (worktree / prefix / 'orchestrator.yaml').write_text(
            f'test_command: bash ./{prefix}_leg.sh\n',
        )
        write_leg(worktree, f'{prefix}_leg.sh', body)
    return await run_full_verification(worktree, orchestrator_config(worktree))
