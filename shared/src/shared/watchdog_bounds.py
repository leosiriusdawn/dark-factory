"""Kill vocabulary for ``shared/src/shared/cli_invoke.py::run_cli_subprocess``'s liveness watchdog, and the invariant that its server-error startup extension never undercuts the startup grace.

Most kills fire on a wall-clock bound; ``MCP_CONNECT_FAILED`` fires on what
the transcript says instead. It is also the single home of the stderr wording
a watchdog kill surfaces.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass

from shared.mcp_connect_status import FailedMcpServer

__all__ = [
    'KillRegime',
    'WatchdogKill',
    'render_kill_stderr',
    'require_non_negative_bound',
    'require_startup_extension_covers_grace',
]


def require_non_negative_bound(label: str, value: float | None) -> None:
    """Raise ValueError unless *value* is unset (None) or a non-negative number of seconds."""
    if value is not None and value < 0:
        raise ValueError(
            f'{label} is {value}; a watchdog bound is a non-negative number of seconds'
        )


def require_startup_extension_covers_grace(
    label: str, *, startup_grace_secs: float, server_error_startup_grace_secs: float | None
) -> None:
    """Raise ValueError unless the server-error extension is unset (None) or at least the startup grace."""
    if server_error_startup_grace_secs is not None and server_error_startup_grace_secs < startup_grace_secs:
        raise ValueError(
            f'{label}: server_error_startup_grace_secs ({server_error_startup_grace_secs}) '
            f'is below startup_grace_secs ({startup_grace_secs}); the server-error '
            f'extension may only move a pre-turn-1 kill later'
        )


class KillRegime(enum.StrEnum):
    STARTUP_GRACE = 'startup_grace'
    WORKING_IDLE = 'working_idle'
    ABSOLUTE_CAP = 'absolute_cap'
    ROLE_CEILING = 'role_ceiling'
    SERVER_ERROR_STARTUP_GRACE = 'server_error_startup_grace'
    MCP_CONNECT_FAILED = 'mcp_connect_failed'

    @property
    def is_time_bound(self) -> bool:
        """Whether a wall-clock bound fired; False only when the transcript reported a required MCP server failed."""
        return self is not KillRegime.MCP_CONNECT_FAILED


@dataclass(frozen=True)
class WatchdogKill:
    """Which bound a watchdog kill fired on, its value, and when it fired.

    ``bound_secs`` is None for an unattributed ``ROLE_CEILING`` kill (a
    ceiling-shaped timeout raised when no role ceiling was configured), and
    always for ``MCP_CONNECT_FAILED``, which no clock bounds.

    ``elapsed_secs`` is measured from the watchdog's start to the KILL
    DECISION, so it reads slightly below the result's ``duration_ms``, which
    also includes the SIGTERM/SIGKILL teardown grace.

    ``idle_secs`` is the figure a ``WORKING_IDLE`` bound governs: the time
    since the transcript last gained a turn. Every ``WORKING_IDLE`` kill
    carries it and no other kill does, since the other bounds govern
    ``elapsed_secs`` itself.

    ``failed_mcp_servers`` names the required servers whose connect failure
    ended the run. Exactly the ``MCP_CONNECT_FAILED`` kill carries them.
    """

    regime: KillRegime
    bound_secs: float | None
    elapsed_secs: float
    idle_secs: float | None = None
    failed_mcp_servers: tuple[FailedMcpServer, ...] = ()

    def __post_init__(self) -> None:
        regime = repr(self.regime.value)
        if not self.regime.is_time_bound:
            if self.bound_secs is not None:
                raise ValueError(
                    f'WatchdogKill regime {regime} has bound_secs={self.bound_secs}; '
                    f'no wall-clock bound fires a non-time kill, so it must be None'
                )
        elif self.bound_secs is None and self.regime is not KillRegime.ROLE_CEILING:
            raise ValueError(
                f'WatchdogKill regime {regime} requires a bound_secs; '
                f'only {KillRegime.ROLE_CEILING.value!r} may be unattributed (None)'
            )
        if bool(self.failed_mcp_servers) is self.regime.is_time_bound:
            raise ValueError(
                f'WatchdogKill regime {regime} has failed_mcp_servers={self.failed_mcp_servers!r}; '
                f'exactly the {KillRegime.MCP_CONNECT_FAILED.value!r} regime carries them'
            )
        require_non_negative_bound(f'WatchdogKill regime {regime} bound_secs', self.bound_secs)
        if self.elapsed_secs < 0:
            raise ValueError(
                f'WatchdogKill regime {regime} has negative elapsed_secs '
                f'({self.elapsed_secs}); elapsed time is a non-negative number of seconds'
            )
        if (self.idle_secs is None) is (self.regime is KillRegime.WORKING_IDLE):
            raise ValueError(
                f'WatchdogKill regime {regime} has idle_secs={self.idle_secs}; '
                f'exactly the {KillRegime.WORKING_IDLE.value!r} regime carries idle_secs'
            )
        if self.idle_secs is not None and self.idle_secs < 0:
            raise ValueError(
                f'WatchdogKill regime {regime} has negative idle_secs '
                f'({self.idle_secs}); idle time is a non-negative number of seconds'
            )


def render_kill_stderr(kill: WatchdogKill, *, sigkilled: bool, cli_stderr: str = '') -> str:
    """The operator-facing stderr line for a watchdog kill, naming the bound that fired.

    *cli_stderr*, the CLI's own stderr tail, follows the line after ``'; '``
    whenever it is non-empty, whichever signal ended the run.

    The prefixes ``'Process terminated after'`` (SIGTERM was enough) and
    ``'Process killed after'`` (SIGKILL was needed) and the ``'timeout'`` token
    are a cross-module contract: ``orchestrator/src/orchestrator/steward.py::_is_timeout_kill``
    matches them as its duck-typed fallback. The ``'timeout'`` token is
    reserved for time-bound kills, so a non-time kill (an MCP connect failure)
    names its servers and their error codes instead.
    """
    if kill.regime.is_time_bound:
        figures = ['bound=unset' if kill.bound_secs is None else f'bound={kill.bound_secs}s']
        if kill.idle_secs is not None:
            figures.append(f'idle={kill.idle_secs:.1f}s')
        detail = f'timeout ({", ".join(figures)})'
    else:
        detail = '(' + ', '.join(
            f'{server.name}: {server.error_code or "unknown"}' for server in kill.failed_mcp_servers
        ) + ')'
    attribution = f'{kill.elapsed_secs:.1f}s: {kill.regime.value} {detail}'
    if sigkilled:
        line = f'Process killed after {attribution} (SIGTERM+SIGKILL)'
    else:
        line = f'Process terminated after {attribution} (SIGTERM)'
    return f'{line}; {cli_stderr}' if cli_stderr else line
