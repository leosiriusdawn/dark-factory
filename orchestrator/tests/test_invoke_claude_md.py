"""A dispatch switched to carry CLAUDE.md sends it in --system-prompt-file with the CLI's own load off (task 10454).

Driven through the public ``invoke_agent`` and its ``runner=`` seam, over
both sub-paths of the Claude chokepoint. The recording runner reads the
system-prompt file while the call is in flight, since it is unlinked after.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from shared.claude_argv import INVOCATION_COST_FLOOR_USD
from shared.cli_result import SubprocessResult
from shared.sysprompt_digest import sysprompt_sha

from orchestrator.agents.invoke import invoke_agent

# The switched-on dispatch spawns `git ls-files` in the session directory.
pytestmark = pytest.mark.medium

#: Spelled as a literal, never imported: the name is the Claude CLI's external contract.
_DISABLE_VAR = 'CLAUDE_CODE_DISABLE_CLAUDE_MDS'

_ROLE_PROMPT = 'You are the role prompt.\nDo the step.'
_PROJECT_BODY = 'Project rule: never stash.'
_USER_BODY = 'User rule: quality first.'
_HIDDEN = 'hidden maintainer note'


@dataclass(frozen=True)
class _Spawn:
    cmd: list[str]
    env: dict[str, str]
    system_prompt: str


class _RecordingRunner:
    """A CliRunner that records each spawn and answers with a successful result."""

    def __init__(self) -> None:
        self.spawns: list[_Spawn] = []

    async def __call__(
        self, cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any,
    ) -> SubprocessResult:
        prompt_file = Path(cmd[cmd.index('--system-prompt-file') + 1])
        self.spawns.append(_Spawn(list(cmd), dict(env), prompt_file.read_text(encoding='utf-8')))
        return SubprocessResult(
            stdout=json.dumps({
                'result': 'ok', 'is_error': False, 'subtype': 'success', 'cost_usd': 0.0,
                'duration_ms': 1, 'num_turns': 1, 'session_id': 'test-session',
            }),
            stderr='',
            returncode=0,
            duration_ms=1,
            timed_out=False,
        )


@contextmanager
def _bwrap_identity_sandbox() -> Iterator[None]:
    """Reach the sandboxed branch through public sandbox_dispatch names only."""
    with (
        patch('orchestrator.agents.sandbox_dispatch.resolve_active_backend', return_value='bwrap'),
        patch(
            'orchestrator.agents.sandbox_dispatch.wrap_command',
            side_effect=lambda cmd, *args, **kwargs: cmd,
        ),
    ):
        yield


_DISPATCH_PATHS = pytest.mark.parametrize(
    ('sandbox_modules', 'dispatch_context'),
    [
        pytest.param(None, nullcontext, id='unsandboxed'),
        pytest.param(['shared'], _bwrap_identity_sandbox, id='sandboxed'),
    ],
)


@pytest.fixture
def session_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A session directory holding CLAUDE.md, with $HOME holding a user CLAUDE.md."""
    home = tmp_path / 'home'
    (home / '.claude').mkdir(parents=True)
    (home / '.claude' / 'CLAUDE.md').write_text(f'{_USER_BODY}\n', encoding='utf-8')
    monkeypatch.setenv('HOME', str(home))
    for var in (_DISABLE_VAR, 'DF_AGENT_CPU_NICE', 'DF_AGENT_CPU_GOVERN'):
        monkeypatch.delenv(var, raising=False)

    workdir = tmp_path / 'wt'
    workdir.mkdir()
    (workdir / 'CLAUDE.md').write_text(
        f'# Rules\n\n<!-- {_HIDDEN} -->\n\n{_PROJECT_BODY}\n', encoding='utf-8',
    )
    return workdir


async def _dispatch(
    workdir: Path,
    sandbox_modules: list[str] | None,
    dispatch_context: Callable[[], AbstractContextManager[None]],
    **kwargs: Any,
) -> _Spawn:
    runner = _RecordingRunner()
    with dispatch_context():
        result = await invoke_agent(
            prompt='hi',
            system_prompt=_ROLE_PROMPT,
            cwd=workdir,
            model='opus',
            max_turns=1,
            max_budget_usd=INVOCATION_COST_FLOOR_USD,
            sandbox_modules=sandbox_modules,
            runner=runner,
            **kwargs,
        )
    assert result.success, f'recorded dispatch did not succeed: {result!r}'
    [spawn] = runner.spawns
    return spawn


@pytest.mark.asyncio
@_DISPATCH_PATHS
async def test_switched_on_prompt_carries_both_files_and_the_cli_load_is_off(
    session_dir: Path, sandbox_modules, dispatch_context,
) -> None:
    spawn = await _dispatch(
        session_dir, sandbox_modules, dispatch_context, claude_md_in_system_prompt=True,
    )

    assert spawn.system_prompt.startswith(_ROLE_PROMPT)
    assert _USER_BODY in spawn.system_prompt
    assert spawn.system_prompt.endswith(f'# Rules\n\n{_PROJECT_BODY}')
    assert _HIDDEN not in spawn.system_prompt
    assert str(session_dir) not in spawn.system_prompt
    assert spawn.env.get(_DISABLE_VAR) == '1'


@pytest.mark.asyncio
@_DISPATCH_PATHS
async def test_a_switched_on_resume_re_passes_the_composed_prompt(
    session_dir: Path, sandbox_modules, dispatch_context,
) -> None:
    spawn = await _dispatch(
        session_dir, sandbox_modules, dispatch_context,
        claude_md_in_system_prompt=True, resume_session_id='sess-r',
    )

    resume_at = spawn.cmd.index('--resume')
    assert spawn.cmd[resume_at + 1] == 'sess-r'
    assert spawn.system_prompt.endswith(_PROJECT_BODY)
    assert spawn.env.get(_DISABLE_VAR) == '1'


@pytest.mark.asyncio
@_DISPATCH_PATHS
@pytest.mark.parametrize(
    'switch',
    [pytest.param({'claude_md_in_system_prompt': False}, id='off'), pytest.param({}, id='omitted')],
)
async def test_switched_off_prompt_is_the_role_prompt_and_the_env_is_untouched(
    session_dir: Path, sandbox_modules, dispatch_context, switch: dict[str, bool],
) -> None:
    spawn = await _dispatch(session_dir, sandbox_modules, dispatch_context, **switch)

    assert spawn.system_prompt == _ROLE_PROMPT
    assert _DISABLE_VAR not in spawn.env


@pytest.mark.asyncio
@_DISPATCH_PATHS
async def test_the_callers_env_overrides_are_not_mutated(
    session_dir: Path, sandbox_modules, dispatch_context,
) -> None:
    caller_env = {'FOO': 'bar'}

    spawn = await _dispatch(
        session_dir, sandbox_modules, dispatch_context,
        claude_md_in_system_prompt=True, env_overrides=caller_env,
    )

    assert caller_env == {'FOO': 'bar'}
    assert spawn.env.get('FOO') == 'bar'
    assert spawn.env.get(_DISABLE_VAR) == '1'


@pytest.mark.asyncio
@_DISPATCH_PATHS
async def test_result_digest_names_the_composed_bytes_the_cli_read(
    session_dir: Path, sandbox_modules, dispatch_context,
) -> None:
    runner = _RecordingRunner()
    with dispatch_context():
        result = await invoke_agent(
            prompt='hi', system_prompt=_ROLE_PROMPT, cwd=session_dir, model='opus',
            max_turns=1, max_budget_usd=INVOCATION_COST_FLOOR_USD, sandbox_modules=sandbox_modules,
            runner=runner, claude_md_in_system_prompt=True,
        )
    [spawn] = runner.spawns

    assert spawn.system_prompt != _ROLE_PROMPT
    assert result.sysprompt_sha == sysprompt_sha(spawn.system_prompt)
