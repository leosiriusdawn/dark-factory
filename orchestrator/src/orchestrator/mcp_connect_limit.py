"""The Claude CLI's MCP connect limit (``MCP_TIMEOUT``): its code default, how an agent env carries it, and the invariant that keeps it below the startup grace."""

from __future__ import annotations

from collections.abc import Mapping

MCP_TIMEOUT_ENV_VAR = 'MCP_TIMEOUT'

# A plan-tools/verdict-tools start is pure CPU: about 2 s at loadavg ~100 and
# 4-26 s of CPU at loadavg 217-264; healthy connects run p50 2.2-3.2 s, p90
# 4-10 s (measured 2026-12-15, task 14082).  The CLI drops a server that
# misses the limit and never retries it.  Rationale: OPERATIONS.md §6
# "The MCP connect limit (MCP_TIMEOUT)".
DEFAULT_MCP_CONNECT_LIMIT_MS: int = 60_000

MCP_CONNECT_LIMIT_GRACE_MARGIN_SECS: float = 30.0

MCP_CONNECT_LIMIT_INVARIANT = 'mcp-connect-limit-below-startup-grace'

# The route label under which the invariant checks DEFAULT_MCP_CONNECT_LIMIT_MS:
# every dispatch that no override reaches (steward, deep reviewer, any role
# without an entry) runs at it.
MCP_CONNECT_LIMIT_DEFAULT_ROUTE = 'code default'


def apply_mcp_startup_env(
    env_overrides: dict[str, str] | None,
) -> dict[str, str]:
    """Return a copy of *env_overrides* with MCP_TIMEOUT set as a default.

    Injects the Claude Code CLI MCP-server connect limit so that a slow, hung,
    or incompatible stdio MCP is dropped within a bounded time and the agent
    still reaches turn 1 — instead of hanging to the SIGTERM wall (the 0-turn
    MCP-startup wedge, reify esc-4415-232).

    Uses ``setdefault`` so an explicit caller value wins (e.g. a configured
    ``role_env_overrides`` entry, or a test passing ``{'MCP_TIMEOUT': '5000'}``).
    """
    merged: dict[str, str] = dict(env_overrides or {})
    merged.setdefault(MCP_TIMEOUT_ENV_VAR, str(DEFAULT_MCP_CONNECT_LIMIT_MS))
    return merged


def parse_mcp_connect_limit_ms(raw: str | None, *, source: str) -> int:
    """Parse a configured MCP_TIMEOUT (ms); None means the code default."""
    if raw is None:
        return DEFAULT_MCP_CONNECT_LIMIT_MS
    if raw.isascii() and raw.isdigit() and int(raw) > 0:
        return int(raw)
    raise ValueError(
        f'{source} {MCP_TIMEOUT_ENV_VAR}={raw!r} is not a positive integer '
        f'number of milliseconds'
    )


def require_mcp_connect_limits_below_startup_grace(
    limits_ms: Mapping[str, int],
    *,
    startup_grace_secs: float,
) -> None:
    """Refuse any route whose limit plus the margin exceeds the startup grace.

    *limits_ms* maps a route label (the code default, or the config entry
    that sets the limit) to its limit in ms.  In headless mode the CLI holds
    turn 1 for up to the connect limit, and a transcript with zero assistant
    turns is killed at the startup grace, so a limit that does not leave the
    margin turns a hung server into a startup-grace kill.
    """
    violators = sorted(
        route for route, limit_ms in limits_ms.items()
        if limit_ms / 1000 + MCP_CONNECT_LIMIT_GRACE_MARGIN_SECS > startup_grace_secs
    )
    if not violators:
        return
    listed = '; '.join(
        f'{route}: {MCP_TIMEOUT_ENV_VAR}={limits_ms[route]} ms' for route in violators
    )
    raise ValueError(
        f'{MCP_CONNECT_LIMIT_INVARIANT}: {listed}. Each limit plus a '
        f'{MCP_CONNECT_LIMIT_GRACE_MARGIN_SECS:g} s margin must not exceed '
        f'timeouts.startup_grace_secs={startup_grace_secs:g} s. Lower the '
        f'{MCP_TIMEOUT_ENV_VAR} on each named config route, or raise '
        f'timeouts.startup_grace_secs (the only fix for a '
        f"'{MCP_CONNECT_LIMIT_DEFAULT_ROUTE}' violation): the CLI holds turn 1 "
        f'for up to the limit and a 0-turn transcript is killed at the grace.'
    )
