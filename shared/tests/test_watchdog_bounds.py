"""Unit tests for ``shared.watchdog_bounds``: the kill vocabulary and its stderr wording."""

from __future__ import annotations

import dataclasses
import re

import pytest

from shared.mcp_connect_status import FailedMcpServer
from shared.watchdog_bounds import (
    KillRegime,
    WatchdogKill,
    render_kill_stderr,
    require_non_negative_bound,
    require_startup_extension_covers_grace,
)


def test_kill_regime_members_match_task_3326_vocabulary():
    assert {member.name: member.value for member in KillRegime} == {
        'STARTUP_GRACE': 'startup_grace',
        'WORKING_IDLE': 'working_idle',
        'ABSOLUTE_CAP': 'absolute_cap',
        'ROLE_CEILING': 'role_ceiling',
        'SERVER_ERROR_STARTUP_GRACE': 'server_error_startup_grace',
        'MCP_CONNECT_FAILED': 'mcp_connect_failed',
    }


#: Stated by hand, member by member: a new KillRegime fails
#: test_every_regime_declares_whether_a_wall_clock_bound_fired until someone
#: states here whether a clock fires it.
_FIRED_BY_A_CLOCK = {
    KillRegime.STARTUP_GRACE: True,
    KillRegime.WORKING_IDLE: True,
    KillRegime.ABSOLUTE_CAP: True,
    KillRegime.ROLE_CEILING: True,
    KillRegime.SERVER_ERROR_STARTUP_GRACE: True,
    KillRegime.MCP_CONNECT_FAILED: False,
}
_TIME_BOUND_REGIMES = [r for r, timed in _FIRED_BY_A_CLOCK.items() if timed]


def test_every_regime_declares_whether_a_wall_clock_bound_fired():
    assert set(_FIRED_BY_A_CLOCK) == set(KillRegime)
    assert {regime: regime.is_time_bound for regime in KillRegime} == _FIRED_BY_A_CLOCK


_STARTUP_KILL = WatchdogKill(KillRegime.STARTUP_GRACE, bound_secs=120.0, elapsed_secs=120.627)


def test_sigterm_line_names_elapsed_regime_bound_and_keeps_cli_stderr():
    assert render_kill_stderr(_STARTUP_KILL, sigkilled=False, cli_stderr='tail') == (
        'Process terminated after 120.6s: startup_grace timeout (bound=120.0s) (SIGTERM); tail'
    )


def test_sigkill_line_names_elapsed_regime_bound_and_keeps_cli_stderr():
    assert render_kill_stderr(_STARTUP_KILL, sigkilled=True, cli_stderr='tail') == (
        'Process killed after 120.6s: startup_grace timeout (bound=120.0s) (SIGTERM+SIGKILL); tail'
    )


@pytest.mark.parametrize('sigkilled', [False, True])
def test_an_empty_cli_stderr_appends_nothing_whichever_signal_ended_the_run(sigkilled):
    line = render_kill_stderr(_STARTUP_KILL, sigkilled=sigkilled)

    assert line.endswith('(SIGTERM+SIGKILL)' if sigkilled else '(SIGTERM)')


def test_server_error_startup_grace_line_names_the_extended_bound():
    kill = WatchdogKill(
        KillRegime.SERVER_ERROR_STARTUP_GRACE, bound_secs=900.0, elapsed_secs=900.4
    )

    assert render_kill_stderr(kill, sigkilled=True) == (
        'Process killed after 900.4s: server_error_startup_grace timeout (bound=900.0s) '
        '(SIGTERM+SIGKILL)'
    )


def test_working_idle_line_names_the_idle_time_its_bound_governs_beside_total_elapsed():
    kill = WatchdogKill(
        KillRegime.WORKING_IDLE, bound_secs=1800.0, elapsed_secs=3605.21, idle_secs=1800.43
    )

    assert render_kill_stderr(kill, sigkilled=True) == (
        'Process killed after 3605.2s: working_idle timeout (bound=1800.0s, idle=1800.4s) '
        '(SIGTERM+SIGKILL)'
    )


def test_a_working_idle_kill_requires_its_idle_time():
    with pytest.raises(ValueError, match=r"'working_idle'.*idle_secs"):
        WatchdogKill(KillRegime.WORKING_IDLE, bound_secs=1800.0, elapsed_secs=3605.0)


@pytest.mark.parametrize('regime', [r for r in KillRegime if r is not KillRegime.WORKING_IDLE])
def test_only_a_working_idle_kill_carries_an_idle_time(regime):
    with pytest.raises(ValueError, match=re.escape(repr(regime.value))):
        WatchdogKill(regime, bound_secs=60.0, elapsed_secs=60.0, idle_secs=60.0)


def test_negative_idle_is_rejected_naming_the_value():
    with pytest.raises(ValueError, match=r"'working_idle'.*-1\.5"):
        WatchdogKill(KillRegime.WORKING_IDLE, bound_secs=60.0, elapsed_secs=60.0, idle_secs=-1.5)


def _kill_at_1800s_bound(regime: KillRegime) -> WatchdogKill:
    idle_secs = 1800.4 if regime is KillRegime.WORKING_IDLE else None
    return WatchdogKill(regime, bound_secs=1800.0, elapsed_secs=1803.271, idle_secs=idle_secs)


@pytest.mark.parametrize('sigkilled', [False, True])
@pytest.mark.parametrize('regime', _TIME_BOUND_REGIMES)
def test_every_rendered_kill_keeps_the_steward_timeout_markers(regime, sigkilled):
    """The cross-module contract matched by ``orchestrator/src/orchestrator/steward.py::_is_timeout_kill``.

    Its duck-typed fallback recognises a timeout kill by the prefix
    ``'Process terminated after'`` or ``'Process killed after'`` plus the
    token ``'timeout'``; every regime and both signal outcomes must keep them.
    """
    kill = _kill_at_1800s_bound(regime)

    line = render_kill_stderr(kill, sigkilled=sigkilled)

    assert line.startswith(('Process terminated after', 'Process killed after'))
    assert 'timeout' in line
    assert kill.regime.value in line
    assert f'bound={kill.bound_secs}s' in line
    assert f'{kill.elapsed_secs:.1f}' in line


def test_unattributed_role_ceiling_renders_bound_unset():
    kill = WatchdogKill(KillRegime.ROLE_CEILING, bound_secs=None, elapsed_secs=1.0)

    assert 'bound=unset' in render_kill_stderr(kill, sigkilled=True)


@pytest.mark.parametrize(
    'regime', [r for r in _TIME_BOUND_REGIMES if r is not KillRegime.ROLE_CEILING]
)
def test_only_role_ceiling_may_be_unattributed(regime):
    with pytest.raises(ValueError, match=re.escape(repr(regime.value))):
        WatchdogKill(regime, bound_secs=None, elapsed_secs=5.0)


def test_negative_bound_is_rejected_naming_the_value():
    with pytest.raises(ValueError, match=r"'working_idle'.*-3\.0"):
        WatchdogKill(KillRegime.WORKING_IDLE, bound_secs=-3.0, elapsed_secs=5.0)


def test_negative_elapsed_is_rejected_naming_the_value():
    with pytest.raises(ValueError, match=r"'absolute_cap'.*-0\.5"):
        WatchdogKill(KillRegime.ABSOLUTE_CAP, bound_secs=60.0, elapsed_secs=-0.5)


@pytest.mark.parametrize('field', dataclasses.fields(WatchdogKill), ids=lambda f: f.name)
def test_watchdog_kill_is_frozen(field):
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(_STARTUP_KILL, field.name, None)


@pytest.mark.parametrize('value', [None, 0.0, 450.0])
def test_an_unset_zero_or_positive_bound_is_accepted(value):
    require_non_negative_bound('timeouts.startup_grace_secs', value)


def test_a_negative_bound_is_rejected_naming_its_label_and_value():
    with pytest.raises(ValueError, match=r'timeouts\.startup_grace_secs.*-450\.0'):
        require_non_negative_bound('timeouts.startup_grace_secs', -450.0)


def test_an_extension_below_the_grace_is_rejected_naming_label_fields_and_values():
    with pytest.raises(ValueError) as excinfo:
        require_startup_extension_covers_grace(
            'timeouts', startup_grace_secs=0.5, server_error_startup_grace_secs=0.1
        )

    message = str(excinfo.value)
    for fragment in ('timeouts', 'server_error_startup_grace_secs', 'startup_grace_secs', '0.5', '0.1'):
        assert fragment in message


@pytest.mark.parametrize('extension', [None, 120.0, 900.0], ids=['unset', 'equal', 'above'])
def test_an_unset_equal_or_larger_extension_is_accepted(extension):
    assert (
        require_startup_extension_covers_grace(
            'timeouts', startup_grace_secs=120.0, server_error_startup_grace_secs=extension
        )
        is None
    )


_PLAN_TOOLS_TIMEOUT = FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT')
_MCP_KILL = WatchdogKill(
    KillRegime.MCP_CONNECT_FAILED, None, 23.43, failed_mcp_servers=(_PLAN_TOOLS_TIMEOUT,)
)


def test_an_mcp_connect_kill_carries_its_failed_servers_and_no_bound():
    assert _MCP_KILL.failed_mcp_servers == (_PLAN_TOOLS_TIMEOUT,)
    assert _MCP_KILL.bound_secs is None


def test_an_mcp_connect_kill_requires_its_failed_servers():
    with pytest.raises(ValueError, match=r"'mcp_connect_failed'.*failed_mcp_servers"):
        WatchdogKill(KillRegime.MCP_CONNECT_FAILED, None, 23.0)


def test_an_mcp_connect_kill_rejects_a_bound_naming_the_value():
    with pytest.raises(ValueError, match=r"'mcp_connect_failed'.*30\.0"):
        WatchdogKill(
            KillRegime.MCP_CONNECT_FAILED, 30.0, 23.0, failed_mcp_servers=(_PLAN_TOOLS_TIMEOUT,)
        )


def test_an_mcp_connect_kill_carries_no_idle_time():
    with pytest.raises(ValueError, match=r"'mcp_connect_failed'.*idle_secs"):
        WatchdogKill(
            KillRegime.MCP_CONNECT_FAILED,
            None,
            23.0,
            idle_secs=5.0,
            failed_mcp_servers=(_PLAN_TOOLS_TIMEOUT,),
        )


@pytest.mark.parametrize('regime', _TIME_BOUND_REGIMES)
def test_only_an_mcp_connect_kill_carries_failed_servers(regime):
    idle_secs = 1.0 if regime is KillRegime.WORKING_IDLE else None
    with pytest.raises(ValueError, match=re.escape(repr(regime.value)) + '.*plan-tools'):
        WatchdogKill(
            regime, 60.0, 60.0, idle_secs=idle_secs, failed_mcp_servers=(_PLAN_TOOLS_TIMEOUT,)
        )


@pytest.mark.parametrize('sigkilled', [False, True])
def test_an_mcp_connect_kill_line_names_servers_and_codes_without_a_timeout_token(sigkilled):
    kill = WatchdogKill(
        KillRegime.MCP_CONNECT_FAILED,
        None,
        23.43,
        failed_mcp_servers=(_PLAN_TOOLS_TIMEOUT, FailedMcpServer('verdict-tools', None)),
    )

    line = render_kill_stderr(kill, sigkilled=sigkilled, cli_stderr='tail')

    assert line.startswith('Process killed after' if sigkilled else 'Process terminated after')
    assert 'mcp_connect_failed' in line
    assert 'plan-tools: CONNECT_TIMEOUT' in line
    assert 'verdict-tools: unknown' in line
    assert 'timeout' not in line
    assert line.endswith('; tail')
    assert '23.4s' in line


def test_an_mcp_connect_kill_line_reads_as_designed():
    assert render_kill_stderr(_MCP_KILL, sigkilled=False) == (
        'Process terminated after 23.4s: mcp_connect_failed (plan-tools: CONNECT_TIMEOUT) (SIGTERM)'
    )
