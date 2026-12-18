"""The caller's prompt BUILDER contract of ``invoke_with_cap_retry`` (tasks 5730, 6657).

``build_prompt`` is a no-arg async callable returning ``str | None``.  The
retry loop consults it inside the acquired slot (or, ungated, at the same
point just before the dispatch) before EVERY dispatch it supplies a prompt
for: every re-dispatch, and the first dispatch too when the caller passes no
``prompt``.  A caller ``prompt``, when given, is the first dispatch's prompt.

On the FIRST dispatch a builder-only call has no earlier prompt to fall back
on: a decline (``None``) or a blank build raises ``ValueError`` and a builder
exception propagates, with no dispatch, no attempt row and the slot released
un-observed.  On a RE-dispatch, a fresh retry sends the built string; a
resumed retry keeps its own continuation prompt but still lets the builder
cancel.  ``None`` cancels: the last attempt's result comes back unretried,
flagged ``retry_aborted`` and never a success.  A builder that raises or
returns a blank string degrades to the last good fresh prompt.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from _usage_gate_test_helpers import make_mock_cost_store

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_invoke import (
    CAP_HIT_RESUME_PROMPT,
    CRASH_RECOVERY_RESUME_PROMPT,
    invoke_with_cap_retry,
)
from shared.cli_result import AgentResult, is_cli_invocation_rejected
from shared.config_dir import TaskConfigDir
from shared.testing import make_gate_mock
from shared.testing_resume_rejection import measured_resume_rejection
from shared.testing_retry_clock import fake_retry_clock
from shared.usage_gate import AccountVerdict

_ORIGINAL = 'the original prompt'
_BUILT = 'BUILT FROM LIVE STATE'


def _ok() -> AgentResult:
    return AgentResult(success=True, output='done', cost_usd=0.5, turns=3, duration_ms=9_000)


def _cap_banner(session_id: str = '') -> AgentResult:
    return AgentResult(
        success=False, output=REAL_CLI_CAP_HIT_MESSAGES[0], cost_usd=0.5, session_id=session_id,
    )


def _cli_rejected() -> AgentResult:
    result = AgentResult(
        success=False,
        output='',
        subtype='error_cli_input_rejected',
        stderr=(
            'Error: Input must be provided either through stdin or as a prompt '
            'argument when using --print\n'
        ),
        turns=0,
        cost_usd=0.0,
        duration_ms=2_100,
    )
    assert is_cli_invocation_rejected(result)
    return result


def _write_progressed_transcript(base: Path, session_id: str) -> None:
    records = [
        {'type': 'user', 'content': 'hi'},
        {
            'type': 'assistant',
            'message': {
                'role': 'assistant',
                'content': [
                    {'type': 'tool_use', 'name': 'Read', 'input': {'file_path': '/tmp/x.py'}},
                ],
            },
        },
    ]
    slug_dir = base / 'projects' / 'myproject'
    slug_dir.mkdir(parents=True, exist_ok=True)
    (slug_dir / f'{session_id}.jsonl').write_text(
        '\n'.join(json.dumps(r) for r in records) + '\n',
    )


@dataclass
class _Trigger:
    """One retry trigger: what the first attempt returns and how the loop is set up."""

    first: AgentResult
    verdicts: list[AccountVerdict] = field(
        default_factory=lambda: [AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED],
    )
    invoke_kwargs: dict[str, Any] = field(default_factory=dict)
    gated: bool = True
    transcript_session: str = ''
    expect_resume: str = ''


_FRESH_TRIGGERS = {
    'cap-hit-no-session': _Trigger(
        first=_cap_banner(), verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
    ),
    'failed-resume': _Trigger(
        first=measured_resume_rejection('sess-caller'),
        invoke_kwargs={'resume_session_id': 'sess-caller'},
    ),
    'auth-failed': _Trigger(
        first=AgentResult(success=False, output='', api_error_status=401, cost_usd=0.0),
        verdicts=[AccountVerdict.AUTH_FAILED, AccountVerdict.SERVED],
    ),
    'zero-output-wedge-on-resume': _Trigger(
        first=AgentResult(
            success=False, output='', cost_usd=0.0, duration_ms=300_000,
            turns=0, session_id='sess-caller', timed_out=True,
        ),
        invoke_kwargs={'resume_session_id': 'sess-caller'},
    ),
    'cli-input-rejected-gated': _Trigger(first=_cli_rejected()),
    'cli-input-rejected-no-gate': _Trigger(first=_cli_rejected(), gated=False),
}

_RESUME_TRIGGER = _Trigger(
    first=_cap_banner(session_id='sess-capped'),
    verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
    transcript_session='sess-capped',
    expect_resume='sess-capped',
)


async def _drive(
    trigger: _Trigger, builder: Any, tmp_path: Path,
) -> tuple[AgentResult, AsyncMock]:
    gate = None
    if trigger.gated:
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['tok-a', 'tok-b']),
            verdicts=trigger.verdicts,
        )
    config_dir = None
    if trigger.transcript_session:
        config_dir = TaskConfigDir('5730-builder-resume', base_dir=tmp_path)
        _write_progressed_transcript(config_dir.path, trigger.transcript_session)
    inv = AsyncMock(side_effect=[trigger.first, _ok()])
    result = await invoke_with_cap_retry(
        gate, 'lbl-builder', config_dir=config_dir,
        prompt=_ORIGINAL, build_prompt=builder, invoke_fn=inv, clock=fake_retry_clock()[1],
        **trigger.invoke_kwargs,
    )
    return result, inv


@pytest.mark.asyncio
class TestBuilderConsultedBeforeEveryRedispatch:
    @pytest.mark.parametrize('name', sorted(_FRESH_TRIGGERS))
    async def test_fresh_retry_dispatches_the_built_prompt(self, name, tmp_path):
        builder = AsyncMock(return_value=_BUILT)

        result, inv = await _drive(_FRESH_TRIGGERS[name], builder, tmp_path)

        assert inv.await_count == 2
        builder.assert_awaited_once_with()
        retry = inv.call_args_list[1].kwargs
        assert 'resume_session_id' not in retry
        assert retry['prompt'] == _BUILT
        assert result.success is True

    async def test_resumed_retry_consults_the_builder_but_keeps_the_resume_prompt(
        self, tmp_path,
    ):
        builder = AsyncMock(return_value=_BUILT)

        _result, inv = await _drive(_RESUME_TRIGGER, builder, tmp_path)

        builder.assert_awaited_once_with()
        retry = inv.call_args_list[1].kwargs
        assert retry['resume_session_id'] == 'sess-capped'
        assert retry['prompt'] == CAP_HIT_RESUME_PROMPT

    async def test_every_retry_reconsults_the_builder(self):
        gate = make_gate_mock(
            account_count=3,
            before_invoke=AsyncMock(side_effect=['tok-a', 'tok-b', 'tok-c']),
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.CAPPED, AccountVerdict.SERVED],
        )
        builder = AsyncMock(side_effect=['BUILT-1', 'BUILT-2'])
        inv = AsyncMock(side_effect=[_cap_banner(), _cap_banner(), _ok()])
        await invoke_with_cap_retry(
            gate, 'lbl', prompt=_ORIGINAL, build_prompt=builder,
            invoke_fn=inv, clock=fake_retry_clock()[1],
        )

        assert builder.await_args_list == [call(), call()]
        assert [c.kwargs['prompt'] for c in inv.call_args_list] == [
            _ORIGINAL, 'BUILT-1', 'BUILT-2',
        ]

    async def test_builder_runs_after_the_wait_immediately_before_dispatch(self):
        order: list[str] = []

        async def acquire(**_kw):
            order.append('acquire')
            return 'tok'

        results = iter([_cap_banner(), _ok()])

        async def dispatch(**_kw):
            order.append('dispatch')
            return next(results)

        async def builder():
            order.append('build')
            return _BUILT

        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=acquire),
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
        )
        await invoke_with_cap_retry(
            gate, 'lbl', prompt=_ORIGINAL, build_prompt=builder,
            invoke_fn=AsyncMock(side_effect=dispatch), clock=fake_retry_clock()[1],
        )

        assert order == ['acquire', 'dispatch', 'acquire', 'build', 'dispatch']


@pytest.mark.asyncio
class TestBuilderReturningNoneCancelsTheRetry:
    @staticmethod
    def _two_account_gate() -> MagicMock:
        leases = iter([('tok-first', 'acct-first'), ('tok-second', 'acct-second')])

        async def acquire(**_kw):
            token, name = next(leases)
            gate.active_account_name = name
            return token

        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=acquire),
            verdicts=[AccountVerdict.CAPPED],
        )
        return gate

    async def test_none_returns_the_last_attempt_unretried_and_never_a_success(self):
        gate = self._two_account_gate()
        capped_attempt = _cap_banner()
        builder = AsyncMock(return_value=None)
        inv = AsyncMock(side_effect=[capped_attempt])
        result = await invoke_with_cap_retry(
            gate, 'lbl', prompt=_ORIGINAL, build_prompt=builder,
            invoke_fn=inv, clock=fake_retry_clock()[1],
        )

        assert inv.await_count == 1
        builder.assert_awaited_once_with()
        assert result is capped_attempt
        assert result.retry_aborted is True
        assert result.success is False
        assert result.account_name == 'acct-first'

    async def test_the_cancelled_slot_is_released_not_settled(self):
        gate = self._two_account_gate()
        builder = AsyncMock(return_value=None)
        await invoke_with_cap_retry(
            gate, 'lbl', prompt=_ORIGINAL, build_prompt=builder,
            invoke_fn=AsyncMock(side_effect=[_cap_banner()]), clock=fake_retry_clock()[1],
        )

        assert call('tok-second') not in gate.confirm_account_ok.call_args_list
        # Only the capped first attempt's cost is added (every observed verdict
        # adds its cost); the cancelled second slot adds none.
        gate.on_agent_complete.assert_called_once_with(_cap_banner().cost_usd)
        assert call('tok-second') in gate.release_probe_slot.call_args_list

    async def test_none_cancels_on_the_no_gate_path(self):
        builder = AsyncMock(return_value=None)
        rejected = _cli_rejected()
        inv = AsyncMock(side_effect=[rejected])
        result = await invoke_with_cap_retry(
            None, 'lbl', prompt=_ORIGINAL, build_prompt=builder, invoke_fn=inv,
        )

        assert inv.await_count == 1
        assert result is rejected
        assert result.retry_aborted is True
        assert result.success is False

    async def test_no_builder_leaves_retry_aborted_false(self, tmp_path):
        result, _inv = await _drive(_FRESH_TRIGGERS['cap-hit-no-session'], None, tmp_path)

        assert result.retry_aborted is False

    async def test_builder_that_never_declines_leaves_retry_aborted_false(self, tmp_path):
        builder = AsyncMock(return_value=_BUILT)

        result, _inv = await _drive(_FRESH_TRIGGERS['cap-hit-no-session'], builder, tmp_path)

        assert result.retry_aborted is False
        assert result.success is True


@pytest.mark.asyncio
class TestBuilderFailureDegradesToTheOriginalPrompt:
    @pytest.mark.parametrize(
        'builder',
        [
            AsyncMock(side_effect=RuntimeError('transient MCP failure')),
            AsyncMock(return_value=''),
            AsyncMock(return_value='   \n'),
        ],
        ids=['raises', 'empty', 'whitespace'],
    )
    async def test_fresh_retry_dispatches_the_original_prompt(
        self, builder, tmp_path, caplog,
    ):
        with caplog.at_level(logging.WARNING, logger='shared.cli_invoke'):
            result, inv = await _drive(
                _FRESH_TRIGGERS['cap-hit-no-session'], builder, tmp_path,
            )

        assert inv.await_count == 2
        assert inv.call_args_list[1].kwargs['prompt'] == _ORIGINAL
        assert result.success is True
        assert result.retry_aborted is False
        assert any(
            r.levelno == logging.WARNING
            and 'lbl-builder' in r.getMessage()
            and 'prompt builder' in r.getMessage()
            for r in caplog.records
        )


@pytest.mark.asyncio
class TestNoBuilderReplaysTheOriginalPrompt:
    @pytest.mark.parametrize('name', sorted(_FRESH_TRIGGERS))
    async def test_fresh_retry_replays_the_original(self, name, tmp_path):
        _result, inv = await _drive(_FRESH_TRIGGERS[name], None, tmp_path)

        assert inv.call_args_list[1].kwargs['prompt'] == _ORIGINAL


def _resume_rejecting_gate() -> MagicMock:
    return make_gate_mock(
        account_count=2,
        before_invoke=AsyncMock(side_effect=['tok-a', 'tok-b']),
        verdicts=[AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED],
    )


@pytest.mark.asyncio
class TestBuilderBuildsTheFirstDispatch:
    """Builder-only calls (no ``prompt=``): the first dispatch is built in the slot."""

    async def test_first_dispatch_is_built_inside_the_slot_from_state_at_acquisition(self):
        order: list[str] = []
        state = {'analysis': 'BEFORE-PARK'}

        async def acquire(**_kw):
            order.append('acquire')
            state['analysis'] = 'AFTER-PARK'
            return 'tok'

        async def build():
            order.append('build')
            return state['analysis']

        async def dispatch(**_kw):
            order.append('dispatch')
            return _ok()

        builder = AsyncMock(side_effect=build)
        inv = AsyncMock(side_effect=dispatch)
        gate = make_gate_mock(
            before_invoke=AsyncMock(side_effect=acquire), verdicts=[AccountVerdict.SERVED],
        )
        result = await invoke_with_cap_retry(
            gate, 'lbl', build_prompt=builder, invoke_fn=inv, clock=fake_retry_clock()[1],
        )

        assert order == ['acquire', 'build', 'dispatch']
        assert inv.call_args.kwargs['prompt'] == 'AFTER-PARK'
        builder.assert_awaited_once_with()
        assert result.success is True

    async def test_a_first_dispatch_decline_raises_and_releases_the_slot_unobserved(self):
        gate = make_gate_mock(
            before_invoke=AsyncMock(return_value='tok-first'), verdicts=[AccountVerdict.SERVED],
        )
        cost_store = make_mock_cost_store()
        inv = AsyncMock(return_value=_ok())
        with pytest.raises(ValueError, match='declined the first dispatch') as excinfo:
            await invoke_with_cap_retry(
                gate, 'lbl-decline', build_prompt=AsyncMock(return_value=None),
                invoke_fn=inv, cost_store=cost_store, clock=fake_retry_clock()[1],
            )

        assert 'lbl-decline' in str(excinfo.value)
        inv.assert_not_awaited()
        assert call('tok-first') in gate.release_probe_slot.call_args_list
        gate.on_agent_complete.assert_not_called()
        gate.confirm_account_ok.assert_not_called()
        cost_store.save_invocation.assert_not_awaited()

    @pytest.mark.parametrize('blank', ['', '   \n'], ids=['empty', 'whitespace'])
    async def test_a_blank_first_build_raises_without_dispatching(self, blank):
        gate = make_gate_mock(verdicts=[AccountVerdict.SERVED])
        inv = AsyncMock(return_value=_ok())
        with pytest.raises(ValueError):
            await invoke_with_cap_retry(
                gate, 'lbl', build_prompt=AsyncMock(return_value=blank),
                invoke_fn=inv, clock=fake_retry_clock()[1],
            )

        inv.assert_not_awaited()

    async def test_a_raising_first_build_propagates_without_dispatching(self):
        boom = RuntimeError('plan.json unreadable')
        gate = make_gate_mock(verdicts=[AccountVerdict.SERVED])
        inv = AsyncMock(return_value=_ok())
        with pytest.raises(RuntimeError) as excinfo:
            await invoke_with_cap_retry(
                gate, 'lbl', build_prompt=AsyncMock(side_effect=boom),
                invoke_fn=inv, clock=fake_retry_clock()[1],
            )

        assert excinfo.value is boom
        inv.assert_not_awaited()

    @pytest.mark.parametrize(
        'second_build',
        [RuntimeError('transient MCP failure'), ''],
        ids=['raises', 'blank'],
    )
    async def test_a_failed_rebuild_degrades_to_the_last_built_prompt(self, second_build):
        trigger = _FRESH_TRIGGERS['cap-hit-no-session']
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['tok-a', 'tok-b']),
            verdicts=trigger.verdicts,
        )
        builder = AsyncMock(side_effect=['BUILT-1', second_build])
        inv = AsyncMock(side_effect=[trigger.first, _ok()])
        result = await invoke_with_cap_retry(
            gate, 'lbl', build_prompt=builder, invoke_fn=inv, clock=fake_retry_clock()[1],
        )

        assert [c.kwargs['prompt'] for c in inv.call_args_list] == ['BUILT-1', 'BUILT-1']
        assert result.success is True

    @pytest.mark.parametrize(
        ('resume_prompt', 'expected'),
        [(None, CRASH_RECOVERY_RESUME_PROMPT), ('pick up the review', 'pick up the review')],
        ids=['crash-recovery', 'named-continuation'],
    )
    async def test_a_caller_resume_sends_its_continuation_and_falls_back_to_a_fresh_build(
        self, resume_prompt, expected,
    ):
        builder = AsyncMock(side_effect=['BUILT-1', 'BUILT-2'])
        builds_at_dispatch: list[int] = []

        results = iter([measured_resume_rejection('sess-caller'), _ok()])

        async def dispatch(**_kw):
            builds_at_dispatch.append(builder.await_count)
            return next(results)

        inv = AsyncMock(side_effect=dispatch)
        result = await invoke_with_cap_retry(
            _resume_rejecting_gate(), 'lbl', build_prompt=builder,
            resume_session_id='sess-caller', resume_prompt=resume_prompt,
            invoke_fn=inv, clock=fake_retry_clock()[1],
        )

        first, second = (c.kwargs for c in inv.call_args_list)
        assert first['resume_session_id'] == 'sess-caller'
        assert first['prompt'] == expected
        assert builds_at_dispatch[0] == 1
        assert 'resume_session_id' not in second
        assert second['prompt'] == 'BUILT-2'
        assert result.success is True

    async def test_resume_delivers_prompt_sends_the_first_build_on_the_resumed_dispatch(self):
        builder = AsyncMock(side_effect=['BUILT-1', 'BUILT-2'])
        inv = AsyncMock(return_value=_ok())
        await invoke_with_cap_retry(
            make_gate_mock(verdicts=[AccountVerdict.SERVED]), 'lbl', build_prompt=builder,
            resume_session_id='sess-caller', resume_delivers_prompt=True,
            invoke_fn=inv, clock=fake_retry_clock()[1],
        )

        first = inv.call_args.kwargs
        assert first['resume_session_id'] == 'sess-caller'
        assert first['prompt'] == 'BUILT-1'

    async def test_neither_prompt_nor_builder_raises_before_the_gate(self):
        before_invoke = AsyncMock(return_value='tok')
        gate = make_gate_mock(before_invoke=before_invoke)
        inv = AsyncMock(return_value=_ok())
        with pytest.raises(ValueError):
            await invoke_with_cap_retry(gate, 'lbl', invoke_fn=inv, clock=fake_retry_clock()[1])

        before_invoke.assert_not_awaited()
        inv.assert_not_awaited()


@pytest.mark.asyncio
class TestUngatedBuilderBuildsTheFirstDispatch:
    """``usage_gate=None`` -- the path TaskWorkflow._invoke takes for a gate-less
    workflow, e.g. orchestrator/tests/test_workflow_resume_on_progress.py's
    ``_invoke_recording``, which patches ``orchestrator.workflow.invoke_agent``
    and runs the real loop."""

    async def test_a_builder_only_call_dispatches_its_one_build(self):
        builder = AsyncMock(return_value=_BUILT)
        inv = AsyncMock(return_value=_ok())
        result = await invoke_with_cap_retry(None, 'lbl', build_prompt=builder, invoke_fn=inv)

        builder.assert_awaited_once_with()
        assert inv.call_args.kwargs['prompt'] == _BUILT
        assert result.success is True

    async def test_a_first_dispatch_decline_raises_without_dispatching(self):
        inv = AsyncMock(return_value=_ok())
        with pytest.raises(ValueError, match='declined the first dispatch'):
            await invoke_with_cap_retry(
                None, 'lbl', build_prompt=AsyncMock(return_value=None), invoke_fn=inv,
            )

        inv.assert_not_awaited()
