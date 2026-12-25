#!/usr/bin/env python3
"""The dashboard tier's supervision row: DASHBOARD_TIER, run by scripts/_supervision.py's liveness pass.

The policy values are plans/dashboard-availability-prd.md §Contract; the
engine's gate order and invariants are OPERATIONS.md §8 "Supervision
invariants". dashboard/dark-factory-dashboard-watchdog.service's ExecStart
runs this file directly every 30 s (dark-factory-dashboard-watchdog.timer),
so it must stay mode 100755.
"""

import os
import sys
from collections.abc import Mapping

import _checkout as _checkout
import _supervision as supervision
from _systemd import JournalLog, Runner, default_runner
from _watchdog_host import WatchdogHost
from shared.fleet_coordination import SUPERVISION_STATE

_KNOB_FALLBACKS: list[str] = []


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    """*name*'s integer value, or *default* when it is unset, not an integer, or below *minimum*.

    A bad value falls back rather than raising, because the row below is built
    at import and a oneshot that dies before main supervises nothing; main
    journals each fallback once per tick.
    """
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        value = minimum - 1
    if value < minimum:
        _KNOB_FALLBACKS.append(
            f"{name}={raw!r} is not an integer of at least {minimum}; using the default {default}"
        )
        return default
    return value


#: Repo checkout the watchdog supervises. Hardcoded rather than derived from
#: __file__ so a stray copy of this script cannot silently supervise a
#: different tree; mirrors orchestrator-watchdog.py:REPO_DIR.
REPO_DIR = "/home/leo/src/dark-factory"

#: §Contract "target": the unit this watchdog restarts. Its drain is bounded by
#: task 3306 (--timeout-graceful-shutdown 8 under TimeoutStopSec=15).
DASHBOARD_UNIT = "dark-factory-dashboard.service"

#: §Contract "probe": the SHALLOW liveness endpoint — dashboard/src/dashboard/
#: app.py's ``@app.get('/api/health') -> {'status': 'ok'}``, no DB access. The
#: deep DB-probing sibling immediately below it in that file is what the
#: retired inline shell used. Only a 200 is healthy (supervision.HttpOk), the
#: inverse of fused-memory's PortAndHttp, where a 503 is alive.
PROBE_URL = os.environ.get(
    "DASHBOARD_WATCHDOG_PROBE_URL", "http://127.0.0.1:8080/api/health"
)

#: §Contract "probe": seconds a single probe may take before it counts as a
#: failure. Well above the shallow handler's real latency (no I/O), well below
#: the timer's 30s cadence so a hung probe cannot overlap the next tick.
PROBE_TIMEOUT = _env_int("DASHBOARD_WATCHDOG_PROBE_TIMEOUT", 5)

#: §Contract "grace": a unit that activated less than this many seconds ago is
#: not probed at all (invariant I5 — never act on a probe that was not run),
#: and its streak is reset. Covers uvicorn startup plus the SPA mount.
GRACE_SECS = _env_int("DASHBOARD_WATCHDOG_GRACE_SECS", 60, minimum=0)

#: §Contract "hysteresis": consecutive failed probes required before ANY
#: actuation. 3 × the timer's OnUnitActiveSec=30 sets the ~90s
#: sustained-outage detection latency. This is the constant name the task's
#: sidecar delivered_check greps ``scripts/`` for — do not rename it.
FAIL_STREAK = _env_int("DASHBOARD_WATCHDOG_FAIL_STREAK", 3)

#: §Contract "ceiling": restarts permitted inside one rolling
#: RATE_WINDOW_SECS. Deliberately a SEPARATE constant from FAIL_STREAK even
#: though both are 3 today — one counts consecutive failed probes, the other
#: counts restarts in a window. Reaching this ceiling files one born-at-L2
#: escalation and STOPS restarting (INV-4, the storm escape).
MAX_RESTARTS = _env_int("DASHBOARD_WATCHDOG_MAX_RESTARTS", 3)

#: §Contract "ceiling": width of the ROLLING window the restart count is
#: measured over (1h). Rolling, not lifetime: epochs older than this are
#: pruned, so a service that misbehaves once a day never trips the ceiling.
RATE_WINDOW_SECS = _env_int("DASHBOARD_WATCHDOG_RATE_WINDOW_SECS", 3600)

#: File-backed escalation queue the storm escape writes into — the same
#: directory dark-factory-orchestrator.yaml's ``escalation.queue_dir`` key
#: configures, so the record is visible to the dashboard and the escalation
#: server without an MCP round-trip. That key holds a RELATIVE path resolved
#: against ``project_root`` (``orchestrator.harness`` joins
#: ``Path(config.project_root) / config.escalation.queue_dir``), which is why
#: this constant is REPO_DIR-anchored rather than a bare relative path.
#: The coupling is pinned by tests/scripts/test_dashboard_watchdog.py::
#: test_b6_escalation_queue_dir_matches_the_configured_escalation_queue_dir, so
#: repointing either ``escalation.queue_dir`` or ``project_root`` fails that
#: test instead of silently sending born-at-L2 ceiling records to a directory
#: nothing reads.
ESCALATION_QUEUE_DIR = os.environ.get(
    "DASHBOARD_WATCHDOG_QUEUE_DIR", os.path.join(REPO_DIR, "data", "escalations")
)

#: String-sentinel task id for an infra escalation with no owning task,
#: following the ``pipeline-landing-tripwire-{sha12}`` precedent in
#: orchestrator/src/orchestrator/merge_skew_tripwire.py — so the L2 is not
#: misattributed to an unrelated numeric task.
ESCALATION_TASK_SENTINEL = "dashboard-watchdog-restart-ceiling"

#: Must carry a ``harness-``/``orchestrator-`` prefix: escalation/src/
#: escalation/submit.py REJECTS a non-sentinel role at the argparse boundary,
#: because the CLI stamps level=2 directly and bypasses the server's chokepoint.
ESCALATION_AGENT_ROLE = "harness-dashboard-watchdog"

#: uv launcher used to run ``escalation submit`` in the escalation project's
#: own environment. Default matches dashboard/dark-factory-dashboard.service's ExecStart.
UV_BIN = os.environ.get("DASHBOARD_WATCHDOG_UV_BIN", "/home/leo/.local/bin/uv")

#: systemd-cat tag every log line carries — ``journalctl --user -t
#: dashboard-watchdog`` is the single place to read this watchdog's decisions.
LOG_TAG = "dashboard-watchdog"

log = JournalLog(LOG_TAG)

DASHBOARD_TIER = supervision.TierSpec(
    name="dashboard",
    units=supervision.StaticUnits((DASHBOARD_UNIT,)),
    startup_grace_secs=GRACE_SECS,
    state_file=SUPERVISION_STATE["dashboard"],
    lease_tier=None,
    liveness=supervision.LivenessPolicy(
        probe=supervision.HttpOk(PROBE_URL, PROBE_TIMEOUT),
        streak=supervision.Streak(FAIL_STREAK, 0),
        revive=supervision.Revive(no_block=False, reset_socket=False),
        storm_escape=supervision.StormEscape(
            MAX_RESTARTS,
            RATE_WINDOW_SECS,
            True,
            ESCALATION_TASK_SENTINEL,
            ESCALATION_AGENT_ROLE,
        ),
    ),
    staleness=None,
)


def watchdog_host(
    *, run: Runner = default_runner, environ: Mapping[str, str] = os.environ
) -> WatchdogHost:
    """The production host, its state path read from *environ* (DASHBOARD_WATCHDOG_STATE)."""
    return WatchdogHost(
        repo_dir=REPO_DIR,
        log=JournalLog(LOG_TAG, run=run),
        run=run,
        environ=environ,
        queue_dir=ESCALATION_QUEUE_DIR,
        uv_bin=UV_BIN,
    )


def main(host: supervision.Host | None = None) -> int:
    """One timer tick; always 0, since a failed oneshot supervises nothing."""
    try:
        host = host or watchdog_host()
        for fallback in _KNOB_FALLBACKS:
            host.warning(fallback)
        supervision.liveness_pass(DASHBOARD_TIER, host)
    except Exception as exc:
        log.warning(f"dashboard liveness pass raised {type(exc).__name__}: {exc}; acting on nothing")
    return 0


if __name__ == "__main__":
    sys.exit(main())
