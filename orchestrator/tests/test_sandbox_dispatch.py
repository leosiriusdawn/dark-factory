"""The orchestrator's sandbox policy and how invoke applies it.

Covers the configured backend preference (``SandboxConfig.backend`` and
``sandbox_dispatch.set_backend``), its fail-open (``wrap_command``) and
fail-closed (``resolve_backend_or_refuse``) application with the escalation
dedup, and ``invoke_agent`` launching through it. The autouse fixtures restore
the process-global preference and dedup state around every test.
"""

from __future__ import annotations

import logging
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import ValidationError
from shared.sandbox import bwrap, landlock
from shared.sandbox.backends import resolve_available_backend
from shared.testing_sandbox import fake_sandbox_probes, forbid_sandbox_probes

from orchestrator.agents import sandbox_dispatch
from orchestrator.agents.invoke import invoke_agent
from orchestrator.agents.sandbox_dispatch import Backend
from orchestrator.build_canon import session_bind_prefix
from orchestrator.config import SandboxConfig

pytestmark = pytest.mark.security_invariant


@pytest.fixture(autouse=True)
def _restore_backend():
    """Snapshot and restore sandbox_dispatch._preferred around every test."""
    saved = sandbox_dispatch.get_backend()
    yield
    sandbox_dispatch.set_backend(saved)


@pytest.fixture(autouse=True)
def _reset_dedup():
    """Reset the process-global escalation-dedup state around every test (task 2908).

    ``resolve_backend_or_refuse()`` keeps a module-global
    ``_escalated_backend_state`` so the fail-closed escalation fires exactly
    once across N refused invocations (INV-4). Clear it before and after each
    test so the dedup decision never leaks between tests.
    """
    sandbox_dispatch._escalated_backend_state = None
    yield
    sandbox_dispatch._escalated_backend_state = None


class TestSetBackendAcceptsValidValues:
    """set_backend() must accept every member of the Backend Literal."""

    def test_accepts_auto(self):
        sandbox_dispatch.set_backend('auto')
        assert sandbox_dispatch.get_backend() == 'auto'

    def test_accepts_bwrap(self):
        sandbox_dispatch.set_backend('bwrap')
        assert sandbox_dispatch.get_backend() == 'bwrap'

    def test_accepts_landlock(self):
        sandbox_dispatch.set_backend('landlock')
        assert sandbox_dispatch.get_backend() == 'landlock'

    def test_accepts_none(self):
        sandbox_dispatch.set_backend('none')
        assert sandbox_dispatch.get_backend() == 'none'


class TestSetBackendRejectsInvalidInput:
    """set_backend() raises TypeError for wrong-type args, ValueError for bad strings."""

    # --- string inputs (right type, wrong value) → ValueError ---

    def test_rejects_unknown_string(self):
        with pytest.raises(ValueError):
            sandbox_dispatch.set_backend('docker')  # type: ignore[arg-type]

    def test_rejects_empty_string(self):
        with pytest.raises(ValueError):
            sandbox_dispatch.set_backend('')  # type: ignore[arg-type]

    # --- non-string inputs (wrong type entirely) → TypeError ---

    def test_rejects_magicmock(self):
        with pytest.raises(TypeError):
            sandbox_dispatch.set_backend(MagicMock())  # type: ignore[arg-type]

    def test_rejects_int(self):
        with pytest.raises(TypeError):
            sandbox_dispatch.set_backend(42)  # type: ignore[arg-type]

    def test_rejects_none_value(self):
        with pytest.raises(TypeError):
            sandbox_dispatch.set_backend(None)  # type: ignore[arg-type]


class TestResolveActiveBackendCorruptionGuard:
    """resolve_active_backend / wrap_command must fail loudly on corrupted _preferred.

    set_backend's input validator blocks corrupt values from entering via the
    public API, so reaching the unknown-backend branch in either function
    means _preferred was mutated directly past the validator. Pre-fix this
    silently fell through to ``return 'none'`` / ``return inner_cmd``,
    disabling sandboxing on the actual agent run. Post-fix it raises.
    """

    def test_resolve_active_backend_raises_on_corrupted_preferred(self):
        sandbox_dispatch._preferred = 'docker'  # type: ignore[assignment]
        with pytest.raises(RuntimeError, match='_preferred is corrupted'):
            sandbox_dispatch.resolve_active_backend()

    def test_wrap_command_raises_on_corrupted_preferred(self, tmp_path):
        sandbox_dispatch._preferred = 'docker'  # type: ignore[assignment]
        with pytest.raises(RuntimeError, match='_preferred is corrupted'):
            sandbox_dispatch.wrap_command(
                inner_cmd=['claude'],
                cwd=Path(tmp_path),
                writable_modules=['mod_a'],
            )


class TestResolveBackendOrRefuse:
    """resolve_backend_or_refuse(): fail-CLOSED single-call resolution (task 2908).

    Mirrors recon's RemediationSandboxUnavailable (task 1935): when sandboxing
    is required (config.sandbox.enabled + role.sandboxed) but no OS backend
    resolves, REFUSE rather than silently running unconfined. The one exception
    is the explicit operator escape hatch: backend='none' runs UNSANDBOXED with
    a WARNING and never refuses (same effect as enabled:false, PRD D4).

    Patching an availability probe at its home module
    (shared.sandbox.landlock.is_landlock_available) drives resolution.
    """

    def test_landlock_available_returns_landlock(self):
        sandbox_dispatch.set_backend('landlock')
        with patch(
            'shared.sandbox.landlock.is_landlock_available',
            return_value=True,
        ):
            assert sandbox_dispatch.resolve_backend_or_refuse() == 'landlock'

    def test_landlock_unavailable_refuses(self):
        sandbox_dispatch.set_backend('landlock')
        with (
            patch(
                'shared.sandbox.landlock.is_landlock_available',
                return_value=False,
            ),
            pytest.raises(sandbox_dispatch.SandboxUnavailable) as excinfo,
        ):
            sandbox_dispatch.resolve_backend_or_refuse()
        assert excinfo.value.should_escalate is True
        assert excinfo.value.backend_state == 'landlock'

    def test_backend_none_returns_none_with_warning(self, caplog):
        """backend='none' is the operator escape hatch: run unsandboxed, WARN, never refuse."""
        sandbox_dispatch.set_backend('none')
        with caplog.at_level(
            logging.WARNING, logger='orchestrator.agents.sandbox_dispatch',
        ):
            result = sandbox_dispatch.resolve_backend_or_refuse()
        assert result == 'none'
        assert any(r.levelno == logging.WARNING for r in caplog.records)
        assert 'unsandboxed' in caplog.text.lower()

    def test_auto_no_backend_available_refuses(self):
        sandbox_dispatch.set_backend('auto')
        with (
            patch(
                'shared.sandbox.landlock.is_landlock_available',
                return_value=False,
            ),
            patch(
                'shared.sandbox.bwrap.is_bwrap_available',
                return_value=False,
            ),
            pytest.raises(sandbox_dispatch.SandboxUnavailable) as excinfo,
        ):
            sandbox_dispatch.resolve_backend_or_refuse()
        assert excinfo.value.backend_state == 'auto'


class TestResolveBackendDedup:
    """Process-global escalation dedup + re-arm (task 2908, INV-4).

    ``resolve_backend_or_refuse()`` must signal escalate exactly ONCE across N
    consecutive refusals for a given backend state, and re-arm (signal again)
    whenever the backend state changes — a recovery (backend becomes
    available), a config change (set_backend to a different backend), or the
    operator 'none' escape hatch. The dedup lives in a process-global keyed on
    the configured backend, re-armed on ANY non-refusing return.
    """

    def test_dedup_across_n_refusals(self):
        """Exactly one should_escalate=True across N (>=3) refused invocations."""
        sandbox_dispatch.set_backend('landlock')
        flags: list[bool] = []
        with patch(
            'shared.sandbox.landlock.is_landlock_available',
            return_value=False,
        ):
            for _ in range(4):
                with pytest.raises(sandbox_dispatch.SandboxUnavailable) as excinfo:
                    sandbox_dispatch.resolve_backend_or_refuse()
                flags.append(excinfo.value.should_escalate)
        assert flags[0] is True
        assert all(flag is False for flag in flags[1:]), (
            f'exactly one escalate-signal expected across N refusals; got {flags}'
        )

    def test_rearm_on_recovery(self):
        """A healthy return between two breaks re-arms the escalate signal."""
        sandbox_dispatch.set_backend('landlock')
        with patch(
            'shared.sandbox.landlock.is_landlock_available',
        ) as mock_ll:
            mock_ll.return_value = False
            with pytest.raises(sandbox_dispatch.SandboxUnavailable) as first:
                sandbox_dispatch.resolve_backend_or_refuse()
            assert first.value.should_escalate is True

            # Recovery: backend becomes available -> healthy return re-arms.
            mock_ll.return_value = True
            assert sandbox_dispatch.resolve_backend_or_refuse() == 'landlock'

            # Re-break: escalate again.
            mock_ll.return_value = False
            with pytest.raises(sandbox_dispatch.SandboxUnavailable) as third:
                sandbox_dispatch.resolve_backend_or_refuse()
            assert third.value.should_escalate is True

    def test_rearm_on_backend_state_change(self):
        """Changing the configured backend (landlock->bwrap) re-arms the signal."""
        sandbox_dispatch.set_backend('landlock')
        with patch(
            'shared.sandbox.landlock.is_landlock_available',
            return_value=False,
        ):
            with pytest.raises(sandbox_dispatch.SandboxUnavailable) as first:
                sandbox_dispatch.resolve_backend_or_refuse()
            assert first.value.should_escalate is True

        sandbox_dispatch.set_backend('bwrap')
        with (
            patch(
                'shared.sandbox.bwrap.is_bwrap_available',
                return_value=False,
            ),
            pytest.raises(sandbox_dispatch.SandboxUnavailable) as second,
        ):
            sandbox_dispatch.resolve_backend_or_refuse()
        assert second.value.should_escalate is True
        assert second.value.backend_state == 'bwrap'

    def test_none_escape_path_rearms(self):
        """The 'none' escape hatch is a non-refusing return -> re-arms the signal."""
        sandbox_dispatch.set_backend('landlock')
        with patch(
            'shared.sandbox.landlock.is_landlock_available',
            return_value=False,
        ):
            with pytest.raises(sandbox_dispatch.SandboxUnavailable) as first:
                sandbox_dispatch.resolve_backend_or_refuse()
            assert first.value.should_escalate is True

        # 'none' escape hatch returns without refusing -> re-arms dedup.
        sandbox_dispatch.set_backend('none')
        assert sandbox_dispatch.resolve_backend_or_refuse() == 'none'

        # Re-break under landlock: escalate again.
        sandbox_dispatch.set_backend('landlock')
        with (
            patch(
                'shared.sandbox.landlock.is_landlock_available',
                return_value=False,
            ),
            pytest.raises(sandbox_dispatch.SandboxUnavailable) as third,
        ):
            sandbox_dispatch.resolve_backend_or_refuse()
        assert third.value.should_escalate is True


# ---------------------------------------------------------------------------
# Test 4: invoke.py dispatches to the correct backend
# ---------------------------------------------------------------------------

class TestInvokeBackendDispatch:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('backend,expect_bwrap,expect_landlock', [
        ('bwrap', True, False),
        ('landlock', False, True),
        ('none', False, False),
    ])
    async def test_dispatches_by_backend(
        self, tmp_path: Path, backend: Backend, expect_bwrap: bool, expect_landlock: bool,
    ):
        sandbox_dispatch.set_backend(backend)
        with patch(
            'shared.sandbox.bwrap.is_bwrap_available', return_value=True,
        ), patch(
            'shared.sandbox.bwrap.build_bwrap_command',
            return_value=['bwrap-wrapped', 'claude'],
        ) as mock_bwrap, patch(
            'shared.sandbox.landlock.is_landlock_available', return_value=True,
        ), patch(
            'shared.sandbox.landlock.build_landlock_command',
            return_value=['landlock-wrapped', 'claude'],
        ) as mock_landlock, patch(
            'asyncio.create_subprocess_exec', new_callable=AsyncMock,
        ) as mock_exec:
            mock_proc = AsyncMock()
            mock_proc.communicate.return_value = (b'{"result": "ok"}', b'')
            mock_proc.returncode = 0
            mock_exec.return_value = mock_proc

            await invoke_agent(
                prompt='test', system_prompt='sys', cwd=tmp_path,
                sandbox_modules=['mod_a'],
            )

            assert mock_bwrap.called == expect_bwrap
            assert mock_landlock.called == expect_landlock


# ---------------------------------------------------------------------------
# Test 5: SandboxConfig has a backend field
# ---------------------------------------------------------------------------

class TestSandboxConfigBackendField:
    def test_default_backend_is_auto(self):
        cfg = SandboxConfig()
        assert cfg.backend == 'auto'

    def test_accepts_landlock(self):
        cfg = SandboxConfig(backend='landlock')
        assert cfg.backend == 'landlock'

    def test_accepts_bwrap(self):
        cfg = SandboxConfig(backend='bwrap')
        assert cfg.backend == 'bwrap'

    def test_accepts_none(self):
        cfg = SandboxConfig(backend='none')
        assert cfg.backend == 'none'

    def test_rejects_garbage(self):
        with pytest.raises(ValidationError):
            SandboxConfig(backend='seccomp-magic')  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# invoke_agent falls through unsandboxed when no backend is available
# ---------------------------------------------------------------------------

class TestInvokeAgentSandboxFallback:
    @pytest.mark.asyncio
    async def test_runs_unsandboxed_when_no_backend_available(self, tmp_path, monkeypatch):
        """When every sandbox backend is unavailable, invoke_agent falls
        through to the shared (unsandboxed) invocation path."""
        claude = tmp_path / 'claude'
        claude.write_text('#!/bin/sh\nexit 0\n')
        claude.chmod(0o755)
        monkeypatch.setenv('CLAUDE_BINARY', str(claude))
        sandbox_dispatch.set_backend('auto')
        with patch('shared.sandbox.bwrap.is_bwrap_available', return_value=False), \
             patch('shared.sandbox.landlock.is_landlock_available', return_value=False), \
             patch('asyncio.create_subprocess_exec', new_callable=AsyncMock) as mock_exec:
            mock_proc = AsyncMock()
            mock_proc.communicate.return_value = (b'{"result": "ok"}', b'')
            mock_proc.returncode = 0
            mock_exec.return_value = mock_proc

            await invoke_agent(
                prompt='test',
                system_prompt='sys',
                cwd=tmp_path,
                sandbox_modules=['mod_a'],
            )
            call_args = mock_exec.call_args[0]
            assert call_args[0] == str(claude)


# ---------------------------------------------------------------------------
# Dispatch resolves through shared.sandbox.backends, row for row
# ---------------------------------------------------------------------------

_PREFERENCES: tuple[Backend, ...] = ('auto', 'bwrap', 'landlock', 'none')
_AVAILABILITY = ((False, False), (False, True), (True, False), (True, True))
_ROWS = [
    pytest.param(preferred, landlock_ok, bwrap_ok, id=f'{preferred}-{landlock_ok:d}{bwrap_ok:d}')
    for preferred in _PREFERENCES
    for landlock_ok, bwrap_ok in _AVAILABILITY
]
_LANDLOCK_ARGV = ['landlock-wrapped', 'claude']
_BWRAP_ARGV = ['bwrap-wrapped', 'claude']


class TestDispatchFollowsSharedResolution:
    """Orchestrator dispatch resolves exactly as shared.sandbox.backends does."""

    @pytest.mark.parametrize(('preferred', 'landlock_ok', 'bwrap_ok'), _ROWS)
    def test_resolve_active_backend_matches_shared(self, monkeypatch, preferred, landlock_ok, bwrap_ok):
        fake_sandbox_probes(monkeypatch, landlock_ok=landlock_ok, bwrap_ok=bwrap_ok)
        sandbox_dispatch.set_backend(preferred)

        assert sandbox_dispatch.resolve_active_backend() == resolve_available_backend(preferred)

    @pytest.mark.parametrize(('preferred', 'landlock_ok', 'bwrap_ok'), _ROWS)
    def test_wrap_command_applies_the_shared_resolution(
        self, monkeypatch, tmp_path, preferred, landlock_ok, bwrap_ok,
    ):
        fake_sandbox_probes(monkeypatch, landlock_ok=landlock_ok, bwrap_ok=bwrap_ok)
        monkeypatch.setattr(landlock, 'build_landlock_command', lambda *a, **k: _LANDLOCK_ARGV)
        monkeypatch.setattr(bwrap, 'build_bwrap_command', lambda *a, **k: _BWRAP_ARGV)
        sandbox_dispatch.set_backend(preferred)
        inner = ['claude', '--print']
        expected = {
            'landlock': _LANDLOCK_ARGV, 'bwrap': _BWRAP_ARGV, 'none': inner,
        }[resolve_available_backend(preferred)]

        assert sandbox_dispatch.wrap_command(inner, tmp_path, ['mod_a']) == expected

    def test_wrap_command_with_none_runs_no_probe(self, monkeypatch, tmp_path):
        forbid_sandbox_probes(monkeypatch)
        sandbox_dispatch.set_backend('none')
        inner = ['claude', '--print']

        assert sandbox_dispatch.wrap_command(inner, tmp_path, ['mod_a']) == inner

    @pytest.mark.parametrize('preferred', ['auto', 'landlock', 'bwrap'])
    def test_wrap_command_warns_when_it_runs_unsandboxed(self, monkeypatch, tmp_path, caplog, preferred):
        fake_sandbox_probes(monkeypatch, landlock_ok=False, bwrap_ok=False)
        sandbox_dispatch.set_backend(preferred)
        inner = ['claude', '--print']

        with caplog.at_level(logging.WARNING, logger='orchestrator.agents.sandbox_dispatch'):
            assert sandbox_dispatch.wrap_command(inner, tmp_path, ['mod_a']) == inner

        warnings = [
            r.getMessage() for r in caplog.records
            if r.name == 'orchestrator.agents.sandbox_dispatch' and r.levelno == logging.WARNING
        ]
        assert any(preferred in message and 'unsandboxed' in message for message in warnings), warnings

    def test_refuse_under_auto_falls_back_to_bwrap(self, monkeypatch):
        fake_sandbox_probes(monkeypatch, landlock_ok=False, bwrap_ok=True)
        sandbox_dispatch.set_backend('auto')

        assert sandbox_dispatch.resolve_backend_or_refuse() == 'bwrap'


_CANON = '/opt/reify-canon/ws'


class TestCanonSessionBind:
    """Task 10785 (PRD C8): a wrapped session sees the lane at CANON, bound before the sandbox helper."""

    def test_the_bind_precedes_the_landlock_helper(self, monkeypatch, tmp_path):
        fake_sandbox_probes(monkeypatch, landlock_ok=True, bwrap_ok=False)
        sandbox_dispatch.set_backend('landlock')
        inner = ['claude', '--print']

        wrapped = sandbox_dispatch.wrap_command(inner, tmp_path, ['mod'], canon_root=_CANON)

        assert wrapped == [
            *session_bind_prefix(_CANON, tmp_path),
            *landlock.build_landlock_command(inner, tmp_path, ['mod'], writable_extras=[]),
        ]
        assert not any('--die-with-parent' in token for token in wrapped)

    def test_an_unset_root_wraps_exactly_as_before(self, monkeypatch, tmp_path):
        fake_sandbox_probes(monkeypatch, landlock_ok=True, bwrap_ok=False)
        sandbox_dispatch.set_backend('landlock')
        inner = ['claude', '--print']

        assert sandbox_dispatch.wrap_command(inner, tmp_path, ['mod'], canon_root='') == (
            landlock.build_landlock_command(inner, tmp_path, ['mod'], writable_extras=[])
        )

    @pytest.mark.parametrize(
        ('preferred', 'landlock_ok'), [('none', True), ('auto', False)], ids=['none', 'unavailable'],
    )
    def test_an_unwrapped_launch_gets_no_bind(self, monkeypatch, tmp_path, preferred, landlock_ok):
        fake_sandbox_probes(monkeypatch, landlock_ok=landlock_ok, bwrap_ok=False)
        sandbox_dispatch.set_backend(preferred)
        inner = ['claude', '--print']

        assert sandbox_dispatch.wrap_command(inner, tmp_path, ['mod'], canon_root=_CANON) == inner

    def test_the_bwrap_backend_gets_no_bind_and_says_so(self, monkeypatch, tmp_path, caplog):
        fake_sandbox_probes(monkeypatch, landlock_ok=False, bwrap_ok=True)
        sandbox_dispatch.set_backend('bwrap')
        inner = ['claude', '--print']

        with caplog.at_level(logging.WARNING, logger='orchestrator.agents.sandbox_dispatch'):
            wrapped = sandbox_dispatch.wrap_command(inner, tmp_path, ['mod'], canon_root=_CANON)

        assert wrapped == bwrap.build_bwrap_command(inner, tmp_path, ['mod'], writable_extras=[])
        warnings = [
            r.getMessage() for r in caplog.records
            if r.name == 'orchestrator.agents.sandbox_dispatch' and r.levelno == logging.WARNING
        ]
        assert any('bwrap' in message and _CANON in message for message in warnings), warnings


class TestWrapCommandWithAResolvedBackend:
    """Task 15129: a caller that already resolved the backend hands it to wrap_command.

    Its own decision and the wrap then read one value, and no availability
    probe runs a second time.
    """

    def test_a_resolved_landlock_is_applied_as_given(self, monkeypatch, tmp_path):
        forbid_sandbox_probes(monkeypatch)
        sandbox_dispatch.set_backend('landlock')
        cwd = tmp_path / 'lane'
        extra = tmp_path / 'extra'
        cwd.mkdir()
        extra.mkdir()
        inner = ['codex', 'exec']

        wrapped = sandbox_dispatch.wrap_command(
            inner, cwd, [], writable_extras=[str(extra)], backend='landlock',
        )

        assert wrapped == landlock.build_landlock_command(inner, cwd, [], writable_extras=[str(extra)])

    def test_a_resolved_none_returns_the_command_unchanged(self, monkeypatch, tmp_path):
        forbid_sandbox_probes(monkeypatch)
        sandbox_dispatch.set_backend('landlock')
        inner = ['codex', 'exec']

        assert sandbox_dispatch.wrap_command(inner, tmp_path, [], backend='none') == inner

    def test_a_resolved_landlock_still_binds_the_lane_at_canon(self, monkeypatch, tmp_path):
        forbid_sandbox_probes(monkeypatch)
        sandbox_dispatch.set_backend('landlock')
        inner = ['codex', 'exec']

        wrapped = sandbox_dispatch.wrap_command(inner, tmp_path, [], canon_root=_CANON, backend='landlock')

        assert wrapped == [
            *session_bind_prefix(_CANON, tmp_path),
            *landlock.build_landlock_command(inner, tmp_path, [], writable_extras=[]),
        ]

    @pytest.mark.parametrize(('preferred', 'level'), [('none', logging.INFO), ('landlock', logging.WARNING)])
    def test_a_resolved_none_logs_the_preference_at_its_level(self, monkeypatch, tmp_path, caplog, preferred, level):
        """The deliberate ``backend: none`` escape hatch logs INFO; a preference that resolved to none warns."""
        forbid_sandbox_probes(monkeypatch)
        sandbox_dispatch.set_backend(preferred)

        with caplog.at_level(logging.INFO, logger='orchestrator.agents.sandbox_dispatch'):
            sandbox_dispatch.wrap_command(['codex'], tmp_path, [], backend='none')

        records = [r for r in caplog.records if r.name == 'orchestrator.agents.sandbox_dispatch']
        assert [r.levelno for r in records] == [level]
        assert f'backend={preferred}' in records[0].getMessage()
