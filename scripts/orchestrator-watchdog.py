#!/usr/bin/env python3
"""Orchestrator escalation-MCP watchdog.

Liveness is the FLEET_TIER row, run by scripts/_supervision.py's liveness
pass over every installed ``orchestrator-*.socket`` unit's service: a new
project's orchestrator is supervised once its socket is installed and
enabled, with no list to edit here. Each unit is probed on its socket's
port and revived through scripts/_systemd.py::Systemd.revive when the port
is not listening, or when the port listens (socket activation holds it
across a dead service) but the unit's ActiveState is in
scripts/_supervision.py::DEAD_ACTIVE_STATES. That covers a lost socket and a
dead-but-enabled service, such as the 2026-05-27 powercut's boot-race
dependency-cancel. It does not see a hung service behind a held socket: the
socket keeps the port listening and the service stays ActiveState=active, so
the probe reads it healthy (task 9854, S24 ε, is the probe for that). A unit
in Result=start-limit-hit is left down and paged
(task 8270). Disabled units are skipped, since disabling is explicit operator
intent. Runs as a oneshot systemd service on a 60-second timer.

Each tick also runs FLEET_TIER's staleness row on scripts/_supervision.py's
staleness pass, the backstop that redeploys the fleet once a running installed
unit started before the newest watched commit; its gate order is in
OPERATIONS.md §8 "Fleet redeploy & watchdog". Pass ``--report`` for a
read-only doctor mode that prints a per-unit staleness table and performs no
mutating systemctl calls.

Each tick also runs scripts/check_dashboard_unit_parity.py, read-only and at
most hourly, and logs a WARNING when the checker reports the installed
dashboard units drifted, overridden by a drop-in, or missing a committed
counterpart. That tier lives in scripts/_watchdog_dashboard_parity.py
(unit_parity_pass() and its --report row, print_unit_parity()).

Invoked by scripts/orchestrator-watchdog.service (launched via
scripts/orchestrator-watchdog.timer).
"""

import os
import shlex
import subprocess
import sys
import time
import urllib.request
from types import ModuleType

import _checkout as _checkout

# Flat siblings in scripts/, found because a directly executed script puts its
# own directory at sys.path[0]; never run this file via `python -m` or `-I`.
import _supervision as supervision
from _systemd import JournalLog, Systemd
from _triage_watchdog import print_triage_status, triage_watchdog_pass
from _watchdog_crash_loop import (
    CRASH_LOOP_AGENT_ROLE,
    CRASH_LOOP_CATEGORY,
    CRASH_LOOP_SENTINEL_PREFIX,
    CRASH_LOOP_SEVERITY,
    RESTART_RATE_ALARM_COUNT,
    RESTART_RATE_ALARM_WINDOW_SECS,
    RESTART_STATUS_PROPS,
    UnitRestartStatus,
    restart_status,
    watchdog_uv_bin,
)
from _watchdog_dashboard_parity import print_unit_parity, unit_parity_pass
from _watchdog_host import WatchdogHost
from _watchdog_state import read_clock_epoch, stamp_clock
from shared.fleet_coordination import (
    FLEET_DEPLOY_CLOCK,
    FM_DEPLOY_CLOCK,
    HEARTBEAT_DIR,
    SUPERVISION_STATE,
    WATCH_CLOSURE,
    Tier,
    report_line,
    resolve,
)

# Skip the port probe for a unit that started within this many seconds.
# Prevents the watchdog from stop→starting an orchestrator that is still
# binding its escalation-MCP port after a fresh (re)start — which would
# produce an indefinite restart loop and quickly exhaust StartLimitBurst.
# Value = 2 × probe interval (60s) to cover worst-case startup latency.
STARTUP_GRACE_SECS = 120

# The watchdog's own systemd unit, which matches the `orchestrator-*.service`
# glob report() enumerates but is no fleet member: it has no installed socket.
WATCHDOG_UNIT_NAME = "orchestrator-watchdog.service"

# fused-memory is the one shared MCP server every orchestrator depends on. It
# is supervised by the FM_TIER row below, run by scripts/_supervision.py's
# passes, as the orchestrator fleet is by FLEET_TIER. Its liveness probe fetches /alive, a
# zero-I/O route served by the same asyncio loop as /health, so a hung loop
# still fails it while a slow backing store does not (task 3765). /health
# stays the readiness signal behind --report's recon-busy line.
FUSED_MEMORY_UNIT = "fused-memory.service"
# Port value matches fused-memory/config/config.yaml's server.port (guarded
# by the drift test in tests/scripts/test_orchestrator_watchdog.py).
FUSED_MEMORY_PORT = 8002
FUSED_MEMORY_HEALTH_URL = f"http://127.0.0.1:{FUSED_MEMORY_PORT}/health"
# /health (fused_memory/server/tools.py:701) runs two sequential backing-store
# probes (FalkorDB, Qdrant), each wrapped in asyncio.timeout(5), so a
# degraded-but-alive server can take ~10s to return its 503. 15s clears that
# ~10s worst case with margin, so only a genuinely wedged loop (no response
# at all) times out here.
FUSED_MEMORY_HEALTH_TIMEOUT_SECS = 15

# The liveness probe's target. Its path is pinned against the server's
# registered routes by tests/scripts/test_orchestrator_watchdog.py. Any HTTP
# answer, an error status included, reads as alive: OPERATIONS.md §8
# "fused-memory liveness revive" says why a 503 must not read as dead.
FUSED_MEMORY_ALIVE_URL = f"http://127.0.0.1:{FUSED_MEMORY_PORT}/alive"
# Not shortened below the /health budget: a transient event-loop stall
# blocks /alive as it blocks /health, and the streak, not this timeout,
# absorbs those (OPERATIONS.md §8).
FUSED_MEMORY_ALIVE_TIMEOUT_SECS = 15

# Working directory shared by every orchestrator-*.service unit; the repo the
# staleness passes diff against, each over its tier's WATCH_CLOSURE row.
REPO_DIR = "/home/leo/src/dark-factory"

# Fleet-wide head start for the polite event-driven restart coordinator
# (PRD: orchestrator-fleet-staleness) before the backstop staleness pass acts
# on the same commit. Env-overridable, mirroring restart-all-orchestrators.sh's
# RESTART_VERIFY_TIMEOUT env-with-default pattern (PRD Open Question 1). A
# missing or malformed value falls back to the default — a typo'd env var
# must not crash the oneshot watchdog.
try:
    STALENESS_GRACE_SECS = int(os.environ["STALENESS_GRACE_SECS"])
except (KeyError, ValueError):
    STALENESS_GRACE_SECS = 1800

# Minimum wall-clock seconds between successive FLEET-WIDE redeploys, shared
# with the event-driven restart coordinator
# (orchestrator.service_restart.StaleServiceRestartCoordinator's
# min_interval_secs, sourced from
# OrchestratorConfig.orchestrator_restart_min_interval_secs, default 259200.0
# = 72h). The watchdog is a systemd oneshot that cannot import the
# orchestrator package, so this is a hardcoded env-mirror of the config
# default (drift-tested in tests/scripts/test_orchestrator_watchdog.py
# against a live OrchestratorConfig, task 2396 Open-Q1) rather than a live
# read of it. 0 disables the cap entirely — but since task 4754 that no longer
# removes EVERY deploy-clock gate from the staleness backstop: the head start
# is measured from the same clock with a summed cap, so a 0 here still leaves
# a STALENESS_GRACE_SECS hold after each verified deploy. Mirrors STALENESS_GRACE_SECS's env-with-default try/except
# pattern immediately above — a typo'd env var must not crash the oneshot
# watchdog.
try:
    ORCH_RESTART_MIN_INTERVAL_SECS = int(os.environ["ORCH_RESTART_MIN_INTERVAL_SECS"])
except (KeyError, ValueError):
    ORCH_RESTART_MIN_INTERVAL_SECS = 259200

# Bounds how long a removal of one of those modules may wait, after it first
# lands on main, before the staleness backstop redeploys the fleet ahead of
# the clock gates above (task 7198; rationale in OPERATIONS.md section 8).
# Same env-with-default idiom as STALENESS_GRACE_SECS.
try:
    MODULE_REMOVAL_GRACE_SECS = int(os.environ["ORCH_MODULE_REMOVAL_GRACE_SECS"])
except (KeyError, ValueError):
    MODULE_REMOVAL_GRACE_SECS = 600

# Path to the shared fleet-deploy clock file: the SAME file
# restart-all-orchestrators.sh stamps (atomically, only on its verified-fresh
# exit-0 path) and the orchestrator's own StaleServiceRestartCoordinator
# reads/seeds from (state_path, task 2371/2396). Resolved through
# shared/src/shared/fleet_coordination.py (C1), whose ORCH_FLEET_DEPLOY_CLOCK
# override lets tests point every tier at a tmp file.
FLEET_DEPLOY_CLOCK_PATH = str(resolve(FLEET_DEPLOY_CLOCK))


# Freshness window for report()'s MERGE-IDLE column (_classify_unit_heartbeat
# below), mirroring restart-all-orchestrators.sh's ORCH_DRAIN_FRESH_WINDOW_SECS
# default so the report's classification matches the drain gate exactly. A
# missing/malformed value falls back to the default — mirrors
# STALENESS_GRACE_SECS's try/except pattern above: a typo'd env var must not
# crash the oneshot watchdog (or report()).
try:
    DRAIN_FRESH_WINDOW_SECS = int(os.environ["ORCH_DRAIN_FRESH_WINDOW_SECS"])
except (KeyError, ValueError):
    DRAIN_FRESH_WINDOW_SECS = 120

# fused-memory's OWN deploy clock, separate from the fleet's so neither tier's
# redeploy moves the other's min interval. restart-fused-memory.sh does not
# stamp it: the redeploy chains `--stamp-fm-deploy-clock` after its verified
# exit 0. Resolved through shared/src/shared/fleet_coordination.py (C1).
FM_DEPLOY_CLOCK_PATH = str(resolve(FM_DEPLOY_CLOCK))

# Minimum seconds between fm staleness redeploys; 0 disables the cap, but the
# head start (STALENESS_GRACE_SECS past it) still holds after each deploy.
try:
    FM_RESTART_MIN_INTERVAL_SECS = int(os.environ["FM_RESTART_MIN_INTERVAL_SECS"])
except (KeyError, ValueError):
    FM_RESTART_MIN_INTERVAL_SECS = 28800

# Fixed transient unit names for the two detached staleness redeploys: a
# second tick cannot register the same name while one is still in flight.
FM_STALENESS_REDEPLOY_UNIT = "fm-staleness-redeploy.service"
FLEET_STALENESS_REDEPLOY_UNIT = "orch-fleet-staleness-redeploy.service"


# fused-memory's dead-unit streak and revive cap (task 3764; sizing in
# OPERATIONS.md §8 "fused-memory liveness revive"). The threshold is clamped
# to at least 1: a non-positive one would revive on every failing check, the
# behaviour the streak exists to remove. A max age or revive interval <= 0
# disables that restriction alone; the instance boundary always applies.
try:
    FM_LIVENESS_STREAK_THRESHOLD = int(os.environ["FM_LIVENESS_STREAK_THRESHOLD"])
except (KeyError, ValueError):
    FM_LIVENESS_STREAK_THRESHOLD = 3
FM_LIVENESS_STREAK_THRESHOLD = max(1, FM_LIVENESS_STREAK_THRESHOLD)

try:
    FM_LIVENESS_STREAK_MAX_AGE_SECS = int(os.environ["FM_LIVENESS_STREAK_MAX_AGE_SECS"])
except (KeyError, ValueError):
    FM_LIVENESS_STREAK_MAX_AGE_SECS = 300

try:
    FM_LIVENESS_RESTART_MIN_INTERVAL_SECS = int(
        os.environ["FM_LIVENESS_RESTART_MIN_INTERVAL_SECS"]
    )
except (KeyError, ValueError):
    FM_LIVENESS_RESTART_MIN_INTERVAL_SECS = 3600

# The orchestrator liveness revive cap (task 8270): the per-unit sibling of
# FM_LIVENESS_RESTART_MIN_INTERVAL_SECS, so a wedged unit is still revived
# within this interval while a crash-looping one is revived at most once per
# it. Sizing: OPERATIONS.md §8. <=0 disables the cap; env-with-fallback. The
# cap's clock is each unit's UnitState.last_revive in FLEET_TIER's state file.
try:
    ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS = int(
        os.environ["ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS"]
    )
except (KeyError, ValueError):
    ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS = 900


def _fm_redeploy_argv() -> tuple[str, ...]:
    """restart-fused-memory.sh --drain, then the clock stamp only on its verified exit 0."""
    restart_script = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "restart-fused-memory.sh"
    )
    stamp_cmd = (
        f"{shlex.quote(sys.executable)} "
        f"{shlex.quote(os.path.abspath(__file__))} --stamp-fm-deploy-clock"
    )
    return ("/bin/bash", "-c", f"{shlex.quote(restart_script)} --drain && {stamp_cmd}")


# The fused-memory tier as one supervision row. The redeploy's setenv carries
# the resolved clock path into the transient unit, which runs under the user
# manager's environment rather than this process's, so the stamp lands on the
# file this process's gates read.
FM_TIER = supervision.TierSpec(
    name=Tier.FUSED_MEMORY.value,
    units=supervision.StaticUnits((FUSED_MEMORY_UNIT,)),
    startup_grace_secs=STARTUP_GRACE_SECS,
    state_file=SUPERVISION_STATE[Tier.FUSED_MEMORY.value],
    lease_tier=Tier.FUSED_MEMORY,
    liveness=supervision.LivenessPolicy(
        probe=supervision.PortAndHttp(FUSED_MEMORY_ALIVE_URL, FUSED_MEMORY_ALIVE_TIMEOUT_SECS),
        streak=supervision.Streak(FM_LIVENESS_STREAK_THRESHOLD, FM_LIVENESS_STREAK_MAX_AGE_SECS),
        revive=supervision.Revive(no_block=True, reset_socket=True),
        revive_cap=supervision.ReviveCap(FM_LIVENESS_RESTART_MIN_INTERVAL_SECS),
    ),
    staleness=supervision.StalenessPolicy(
        start_property=supervision.StartProperty.ACTIVE_ENTER,
        watched_paths=WATCH_CLOSURE[Tier.FUSED_MEMORY],
        clock=FM_DEPLOY_CLOCK,
        min_interval_secs=FM_RESTART_MIN_INTERVAL_SECS,
        head_start_secs=STALENESS_GRACE_SECS,
        redeploy=supervision.Redeploy(
            FM_STALENESS_REDEPLOY_UNIT,
            _fm_redeploy_argv(),
            {"FM_DEPLOY_CLOCK": FM_DEPLOY_CLOCK_PATH},
        ),
    ),
)


# The orchestrator fleet as one supervision row over every installed
# orchestrator-*.socket unit; OPERATIONS.md §8 "Fleet redeploy & watchdog".
FLEET_TIER = supervision.TierSpec(
    name=Tier.ORCHESTRATOR_FLEET.value,
    units=supervision.InstalledSockets("orchestrator-*.socket"),
    startup_grace_secs=STARTUP_GRACE_SECS,
    state_file=SUPERVISION_STATE[Tier.ORCHESTRATOR_FLEET.value],
    lease_tier=Tier.ORCHESTRATOR_FLEET,
    liveness=supervision.LivenessPolicy(
        probe=supervision.PortAndActiveState(),
        streak=supervision.Streak(1, 300),
        revive=supervision.Revive(no_block=True, reset_socket=True),
        revive_cap=supervision.ReviveCap(ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS),
        crash_loop=supervision.CrashLoopPolicy(
            count=RESTART_RATE_ALARM_COUNT,
            window_secs=RESTART_RATE_ALARM_WINDOW_SECS,
            page_sentinel=CRASH_LOOP_SENTINEL_PREFIX,
            agent_role=CRASH_LOOP_AGENT_ROLE,
            severity=CRASH_LOOP_SEVERITY,
            category=CRASH_LOOP_CATEGORY,
        ),
    ),
    staleness=supervision.StalenessPolicy(
        start_property=supervision.StartProperty.EXEC_MAIN_START,
        watched_paths=WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET],
        clock=FLEET_DEPLOY_CLOCK,
        min_interval_secs=ORCH_RESTART_MIN_INTERVAL_SECS,
        head_start_secs=STALENESS_GRACE_SECS,
        redeploy=supervision.Redeploy(
            FLEET_STALENESS_REDEPLOY_UNIT,
            (os.path.join(REPO_DIR, "scripts", "restart-all-orchestrators.sh"), "--drain"),
        ),
        removal_waiver=supervision.RemovalWaiver(
            WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET], MODULE_REMOVAL_GRACE_SECS
        ),
    ),
)


log = JournalLog("orchestrator-watchdog")


def _systemd_reader() -> Systemd:
    """A Systemd whose failure warnings go to the module's journal as it is at call time."""
    return Systemd(warn=log.warning)


def _enumerate_running_units() -> list[str]:
    """The running ``orchestrator-*.service`` units, the watchdog's own excluded.

    The same enumeration scripts/restart-all-orchestrators.sh runs, so the
    staleness pass and ``--report`` cover exactly the units restart-all touches
    and a new project is covered with no watchdog change. A failed enumeration
    is no units. WATCHDOG_UNIT_NAME is excluded explicitly, so no caller relies
    on oneshot SUB-state timing to keep the watchdog from restarting itself.
    """
    return [
        unit
        for unit in _systemd_reader().running_units("orchestrator-*.service")
        if unit != WATCHDOG_UNIT_NAME
    ]


def _unit_start_epoch(unit: str) -> int | None:
    """*unit*'s ``ExecMainStartTimestamp`` as a Unix epoch, or None.

    Directly comparable to git's ``%ct`` committer epoch. None (never started,
    or the probe failed) means staleness cannot be determined.
    """
    show = _systemd_reader().show(unit, "ExecMainStartTimestamp")
    return None if show is None else show.epoch("ExecMainStartTimestamp")


def _newest_watched_commit_epoch() -> int | None:
    """Return the newest committer epoch touching the orchestrator closure on HEAD, or None.

    Runs ``git -C REPO_DIR log -1 --format=%ct HEAD -- <paths>`` over
    WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET], which both staleness modes read.
    Committer time approximates landing time (the merge queue rebases
    immediately before merging; direct-to-main commits are committed at
    landing) — file mtimes are rejected as a source since they drift under
    editor/checkout perturbation with no provenance.

    Returns None if no commit touches the watched paths (confirmed real
    behavior: git exits 0 with EMPTY stdout in this case — this must be
    treated as undeterminable, not epoch 0, or every unit would look
    infinitely stale), on a non-zero exit, on unparseable stdout, or on any
    subprocess/OS error. Callers must treat None as "staleness cannot be
    determined this tick".
    """
    try:
        result = subprocess.run(
            [
                "git",
                "-C",
                REPO_DIR,
                "log",
                "-1",
                "--format=%ct",
                "HEAD",
                "--",
                *WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET],
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if result.returncode != 0:
            return None
        stdout = result.stdout.strip()
        if not stdout:
            return None
        try:
            return int(stdout)
        except ValueError:
            return None
    except Exception as exc:
        log.warning(
            f"_newest_watched_commit_epoch: swallowed {exc!r}; "
            "returning None (staleness undeterminable this tick)"
        )
        return None


def _read_last_fleet_deploy_epoch() -> float | None:
    """Return the last verified fleet-deploy epoch from FLEET_DEPLOY_CLOCK_PATH, or None.

    Reads the same ``{ts, iso}`` JSON schema
    ``StaleServiceRestartCoordinator._load_last_fire_wall`` reads and
    ``restart-all-orchestrators.sh``'s ``stamp_fleet_deploy_clock`` writes, so
    all three tiers agree on the shared clock's format.

    Fail-open via read_clock_epoch, mirroring ``_load_last_fire_wall``:
    returns None (never raises) when the file is missing (no fleet deploy has
    ever verified fresh, or a fresh checkout with no data/ yet), or when it is
    corrupt, unreadable, or missing its ``ts`` key. Callers must treat None as
    "the min-interval cap does not apply" (fail toward restarting, not toward
    silence). Reads FLEET_DEPLOY_CLOCK_PATH at CALL time, not at def time, so
    tests that monkeypatch the module global still work.
    """
    return read_clock_epoch(FLEET_DEPLOY_CLOCK_PATH, "fleet-deploy clock", log)


def _stamp_fm_deploy_clock() -> None:
    """Atomically stamp FM_DEPLOY_CLOCK_PATH with the current ``{ts, iso, ...}`` stamp.

    Python analogue of restart-all-orchestrators.sh's stamp_fleet_deploy_clock
    (mkdir -p, mktemp a sibling, write, atomic rename). Needed because
    restart-fused-memory.sh — unlike restart-all-orchestrators.sh — does NOT
    stamp its own clock; the watchdog owns fm's clock. Called ONLY from the
    ``--stamp-fm-deploy-clock`` CLI subcommand, which FM_TIER's redeploy
    chains after restart-fused-memory.sh's verified exit-0 (``&&``), so the fm
    clock advances only after a genuinely-verified restart (I2: a failed fm
    restart can never silence the backstop).

    Fail-soft: makedirs / temp-file / rename errors are logged and swallowed
    by atomic_write_json (the temp file, if created, is unlinked) rather than
    raised — a stamp failure must not crash the detached unit. The backstop
    still self-heals via ActiveEnterTimestamp next tick, so the clock is only a
    secondary flap-guard.

    Thin wrapper over the shared stamp_clock helper (task 3764), which owns
    the ``{ts, iso, source, pytest_session}`` payload schema and the
    atomic-write dance. Reads FM_DEPLOY_CLOCK_PATH at CALL time, not at def
    time, so tests that monkeypatch the module global still work.
    """
    stamp_clock(FM_DEPLOY_CLOCK_PATH, log)


def _unit_restart_status(unit: str) -> UnitRestartStatus:
    """*unit*'s systemd NRestarts and Result for --report's RESTARTS column; None in a field that cannot be read."""
    return restart_status(_systemd_reader().show(unit, *RESTART_STATUS_PROPS))


def _format_epoch(epoch: int | None) -> str:
    """Render a Unix epoch as a UTC timestamp string, or 'unknown' for None."""
    if epoch is None:
        return "unknown"
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(epoch))


def _render_age_hours(epoch: float | None) -> str:
    """Render *epoch* as an age in hours to one decimal, or 'unknown' for None.

    The fleet table's DEPLOY-AGE column. The fused-memory section's ages use
    the same rendering in scripts/_supervision.py::report, which the fleet
    table joins when it moves onto the engine.
    """
    if epoch is None:
        return "unknown"
    return f"{(time.time() - epoch) / 3600:.1f}h"


def _classify_unit_heartbeat(unit: str, now: float) -> str:
    """Classify *unit*'s merge-idle heartbeat for report()'s MERGE-IDLE column.

    Classifies _unit_heartbeat's reading with scripts/drain_check.py's
    classify() (task 2397, γ) via a lazy import, so this column predicts
    restart-all-orchestrators.sh's drain gate exactly rather than risking a
    reimplementation drifting from it. report() (doctor mode) is the ONLY
    caller — the timer path's passes never import drain_check at all.

    Fail-soft: any exception (drain_check missing/unimportable, an
    unresolvable fleet dir, or anything else) is swallowed and degrades this
    single column to 'unknown' rather than breaking report() as a whole.
    """
    try:
        drain_check = _import_drain_check()
        return drain_check.classify(_unit_heartbeat(unit), now, DRAIN_FRESH_WINDOW_SECS)
    except Exception as exc:
        log.warning(
            f"_classify_unit_heartbeat({unit!r}): swallowed {exc!r}; returning 'unknown'"
        )
        return "unknown"


def _import_drain_check() -> ModuleType:
    """Import scripts/drain_check.py, the one reader of the fleet heartbeat files.

    Inserts this module's own directory onto sys.path (guarded — a no-op if
    already present, e.g. via tests/scripts/conftest.py under test) so
    ``import drain_check`` resolves regardless of how this script was invoked.
    """
    scripts_dir = os.path.dirname(os.path.abspath(__file__))
    if scripts_dir not in sys.path:
        sys.path.insert(0, scripts_dir)
    import drain_check

    return drain_check


def _render_code_sha(deployed_sha: object) -> str:
    """Render a heartbeat's ``deployed_sha`` block for report()'s CODE-SHA column.

    The first 12 hex digits of the sha the unit's wire path was imported from
    (task 6565), suffixed ``?`` when indeterminate and ``*`` when a tracked
    wire-path file was dirty, so either flag is visible without hand-reading
    JSON.  ``none`` when the block is absent or null: a pre-6565 unit, or one
    that could not read its own checkout.
    """
    if not isinstance(deployed_sha, dict) or not isinstance(deployed_sha.get("sha"), str):
        return "none"
    flags = ("?" if deployed_sha.get("indeterminate") else "") + (
        "*" if deployed_sha.get("dirty_wire_path") else ""
    )
    return f"{deployed_sha['sha'][:12]}{flags}"


def _unit_heartbeat(unit: str) -> dict | None:
    """*unit*'s fleet heartbeat; None when the file is missing, unreadable, not JSON or not an object.

    Raises when drain_check cannot be imported or the fleet dir cannot be
    resolved; each caller degrades its own column or line for that.
    """
    drain_check = _import_drain_check()
    return drain_check._read_heartbeat(
        drain_check.heartbeat_path(resolve(HEARTBEAT_DIR), unit)
    )


def _unit_code_sha(unit: str) -> str:
    """CODE-SHA for *unit*, read from its fleet heartbeat; 'unknown' on any read error.

    Cross-check against the unit's START with
    ``git rev-parse 'main@{<START>}'``.  Fail-soft like
    _classify_unit_heartbeat: an error degrades this one column, logged.
    """
    try:
        heartbeat = _unit_heartbeat(unit)
    except Exception as exc:
        log.warning(f"_unit_code_sha({unit!r}): swallowed {exc!r}; returning 'unknown'")
        return "unknown"
    return _render_code_sha(None if heartbeat is None else heartbeat.get("deployed_sha"))


def _unit_verify_host_benches(unit: str) -> list[dict]:
    """The benched verify hosts *unit*'s fleet heartbeat reports (task 9050); [] when unknown.

    A heartbeat without the field (a pre-9050 unit), and a heartbeat file
    that is missing, unreadable or corrupt (:func:`_unit_heartbeat` reads
    all three as None), report no benches, unlogged, as CODE-SHA reads
    'none' for them.  An error resolving the heartbeat, or a field that is
    not a list, degrades this one unit, logged.
    """
    try:
        heartbeat = _unit_heartbeat(unit)
    except Exception as exc:
        log.warning(f"_unit_verify_host_benches({unit!r}): swallowed {exc!r}; returning []")
        return []
    benches = None if heartbeat is None else heartbeat.get("verify_host_benches", [])
    if benches is None:
        return []
    if not isinstance(benches, list):
        log.warning(
            f"_unit_verify_host_benches({unit!r}): heartbeat carries no verify_host_benches "
            f"list ({benches!r}); returning []"
        )
        return []
    return [bench for bench in benches if isinstance(bench, dict)]


_BENCH_REASON_MAX_CHARS = 160


def _render_bench(bench: dict) -> str:
    rendered = f"{bench.get('host')}={bench.get('quarantine_class')}"
    reason = bench.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        return rendered
    first_line = reason.strip().splitlines()[0]
    if len(first_line) > _BENCH_REASON_MAX_CHARS:
        first_line = f"{first_line[:_BENCH_REASON_MAX_CHARS]}…"
    return f"{rendered} ({first_line})"


def _format_verify_host_benches(units: list[str]) -> list[str]:
    """One VERIFY-HOST-BENCHES line per unit reporting benched verify hosts, or the one 'none' line."""
    lines = []
    for unit in units:
        benches = _unit_verify_host_benches(unit)
        if benches:
            lines.append(
                f"VERIFY-HOST-BENCHES {unit}: " + "; ".join(_render_bench(b) for b in benches)
            )
    return lines or ["VERIFY-HOST-BENCHES: none"]


def report(host: supervision.Host) -> int:
    """Print a per-unit staleness table for the fleet; return 1 iff any running unit is stale.

    Read-only doctor mode (I7): performs zero mutating systemctl calls, only
    the same reads staleness_pass uses (list-units / show / git log) via
    _enumerate_running_units, _newest_watched_commit_epoch, and
    _unit_start_epoch. The rows are the running fleet, then each installed
    ``orchestrator-*.socket`` unit that is not running, in socket order.

    A unit's verdict is 'unknown' (not 'stale') when either epoch is
    undeterminable; an 'unknown' verdict does not force a non-zero exit —
    only a confirmed-stale unit does. An installed unit that is not running
    reads 'not-running' and never moves the exit code: systemd keeps its last
    start timestamp, so comparing it would call a dead unit 'stale', yet
    staleness_pass only restarts running units, and a dead one is the
    liveness pass's to revive.

    IMPORTANT: the verdict reflects raw start_epoch-vs-commit_epoch staleness
    only. It does NOT evaluate the is_unit_enabled, STARTUP_GRACE_SECS,
    ORCH_RESTART_MIN_INTERVAL_SECS, min-interval-anchored head-start
    (_within_fleet_staleness_head_start, task 4754), or STALENESS_GRACE_SECS
    restraint gates that staleness_pass() applies before actually restarting
    a unit — a unit reported 'stale' here may be one that staleness_pass()
    will (correctly) leave alone this tick because it is disabled, within its
    startup grace window, inside the fleet-deploy min-interval window, still
    inside the head start that window's opening started, or the newest watched
    commit is still within the fleet-wide commit-grace window. The DEPLOY-AGE
    column below surfaces the clock age a reader needs to predict the two
    clock gates. Treat 'stale' as
    "not running code from the newest watched commit", not as a prediction
    that a restart is imminent.

    DEPLOY-AGE is a single fleet-wide value (age since the shared
    fleet-deploy clock read via _read_last_fleet_deploy_epoch, task 2396 β)
    rendered as hours-to-one-decimal and repeated on every row, like the
    existing NEWEST WATCHED COMMIT column; 'unknown' when the clock is
    absent/unreadable.

    CODE-SHA is the commit each unit's verify wire path was imported from, read
    from its fleet heartbeat (task 6565; rendered by _render_code_sha).

    MERGE-IDLE is each unit's per-unit merge-idle heartbeat verdict
    (idle/busy/stale/absent/unknown), classified by _classify_unit_heartbeat
    via a lazy reuse of scripts/drain_check.py (task 2397 γ) so it predicts
    restart-all-orchestrators.sh's drain gate exactly. WOULD-DEFER is 'yes'
    iff MERGE-IDLE is 'busy' — the only verdict the drain gate actually
    defers on; idle proceeds immediately and stale/absent proceed after the
    gate's short unknown-grace.

    RESTARTS is each unit's systemd NRestarts/Result (task 8270), read by
    _unit_restart_status with ``show`` only; ``?`` marks an unreadable field.
    It sits left of VERDICT, as one whitespace-free token, so the readers that
    index rows by whitespace position keep their indices. NRestarts counts only
    Restart= restarts and resets on any manual start; OPERATIONS.md §8,
    "Crash loop", says what the detector does with it.

    LIVENESS is what this tick's FLEET_TIER liveness pass would do with the
    unit, from scripts/_supervision.py::liveness_coverage on *host*: the same
    installed-socket enumeration and gates the pass walks. ``unwatched`` marks
    a unit with no installed socket. When the enumeration found no socket at
    all, every row reads ``unknown`` instead, since the real Systemd reports a
    failed ``list-unit-files`` as no sockets. It sits between RESTARTS and
    VERDICT.

    FLEET-LEASE is one LINE per tier above the table (task 4755, PRD C2),
    orchestrator-fleet then fused-memory, not a column: each is one fact about
    a whole tier. shared/src/shared/fleet_coordination.py::report_line renders
    it with the tier's LeaseState, so an operator sees, without hand-reading
    JSON, why the backstop and the coordinator are declining to redeploy.

    VERIFY-HOST-BENCHES (task 9050) is a fleet LINE printed right after
    FLEET-LEASE, not a column, for the same reason: one line per unit whose
    heartbeat reports benched verify hosts, each as ``host=class (reason)``,
    or one ``none`` line. It answers "why is this verify host idle" (a
    'power' bench is a laptop draining its battery) and is read-only too.

    Read-only: report() never writes the fleet-deploy clock file, never
    creates, rewrites or removes the lease, its sweep locks or its body lock,
    and issues zero mutating systemctl calls (I8).
    """
    commit_epoch = _newest_watched_commit_epoch()
    running = _enumerate_running_units()
    coverage = {
        covered.unit: covered.coverage.value
        for covered in supervision.liveness_coverage(FLEET_TIER, host)
    }
    units = [*running, *(unit for unit in coverage if unit not in running)]
    unenumerated = "unwatched" if coverage else "unknown"
    now = time.time()
    deploy_age_str = _render_age_hours(_read_last_fleet_deploy_epoch())

    commit_str = _format_epoch(commit_epoch)
    print(
        "NOTE: verdict reflects raw start-time-vs-commit staleness only; it "
        "does not account for the enabled / startup-grace / min-interval / "
        "head-start / commit-grace restraint gates staleness_pass() applies "
        "before actually restarting a unit."
    )
    for tier in Tier:
        print(report_line(tier, now=now, log=log))
    for line in _format_verify_host_benches(running):
        print(line)
    print(
        f"{'UNIT':<50} {'START':<24} {'CODE-SHA':<14} {'NEWEST WATCHED COMMIT':<24} "
        f"{'RESTARTS':<20} {'LIVENESS':<16} {'VERDICT':<12} {'DEPLOY-AGE':<12} "
        f"{'MERGE-IDLE':<12} WOULD-DEFER"
    )

    any_stale = False
    for unit in units:
        start_epoch = _unit_start_epoch(unit)
        start_str = _format_epoch(start_epoch)
        if unit not in running:
            verdict = "not-running"
        elif start_epoch is None or commit_epoch is None:
            verdict = "unknown"
        elif start_epoch < commit_epoch:
            verdict = "stale"
            any_stale = True
        else:
            verdict = "fresh"
        merge_verdict = _classify_unit_heartbeat(unit, now)
        would_defer = "yes" if merge_verdict == "busy" else "no"
        code_sha = _unit_code_sha(unit)
        restarts = _unit_restart_status(unit).render()
        liveness = coverage.get(unit, unenumerated)
        print(
            f"{unit:<50} {start_str:<24} {code_sha:<14} {commit_str:<24} "
            f"{restarts:<20} {liveness:<16} {verdict:<12} {deploy_age_str:<12} "
            f"{merge_verdict:<12} {would_defer}"
        )

    return 1 if any_stale else 0


def _fused_memory_recon_busy_verdict() -> str:
    """Classify fused-memory's in-flight reconciliation state for ``--report``.

    Reuses scripts/recon_busy_check.py's parse_health()/classify() (task 2703
    δ) via a lazy import — the SAME busy/idle/unreachable classifier
    restart-fused-memory.sh reads, for its hand-run default gate and for the
    runs a timed-out drain names — rather than risking a reimplementation
    drifting from it. Mirrors
    _classify_unit_heartbeat's lazy-reuse-of-a-sibling-script pattern.

    Fetches FUSED_MEMORY_HEALTH_URL's body and runs it through
    parse_health()+classify():
      - 'busy'        — a full reconciliation cycle is in flight
      - 'idle'        — no cycle running (recon_busy empty/absent)
      - 'unreachable' — the endpoint answered with a blank/unparseable body
      - 'unknown'     — the fetch/import itself failed (fail-soft, logged)

    Read-only: no restart, no clock write, no mutating call. Any exception
    (recon_busy_check missing/unimportable, the /health fetch failing, or
    anything else) is swallowed and degrades this single column to 'unknown'
    rather than breaking ``--report``.

    Inserts this module's own directory onto sys.path (guarded — a no-op if
    already present, e.g. via tests/scripts/conftest.py under test) so
    ``import recon_busy_check`` resolves regardless of how this script was
    invoked.
    """
    try:
        scripts_dir = os.path.dirname(os.path.abspath(__file__))
        if scripts_dir not in sys.path:
            sys.path.insert(0, scripts_dir)
        import recon_busy_check

        with urllib.request.urlopen(
            FUSED_MEMORY_HEALTH_URL, timeout=FUSED_MEMORY_HEALTH_TIMEOUT_SECS
        ) as resp:
            body = resp.read().decode("utf-8", errors="replace")
        return recon_busy_check.classify(recon_busy_check.parse_health(body))
    except Exception as exc:
        log.warning(
            f"_fused_memory_recon_busy_verdict: swallowed {exc!r}; returning 'unknown'"
        )
        return "unknown"


def _cli(argv: list[str] | None = None, *, host: supervision.Host | None = None) -> int:
    """Dispatch the CLI: ``--stamp-fm-deploy-clock`` / ``--report`` / timer path.

    With no *argv*, reads ``sys.argv[1:]``. *host* is what the supervision
    passes run on, the real WatchdogHost unless a caller injects one.

    ``--stamp-fm-deploy-clock`` (checked first) stamps fused-memory's deploy
    clock and returns 0, running nothing else: FM_TIER's redeploy chains it
    after a verified ``restart-fused-memory.sh --drain``.

    ``--report`` prints the fleet report(), the fused-memory supervision
    section, its recon-busy line, then the dashboard unit-parity and
    write-triage rows, and returns report()'s own exit code. No timer-path
    pass runs under it, so it mutates nothing (I7).

    Otherwise the timer path: the liveness passes, then the staleness passes,
    each FLEET_TIER's then FM_TIER's, then unit_parity_pass and triage_watchdog_pass,
    and returns 0. Revives run ahead of deploys (I5) and the observational
    passes last. Unknown flags fall through to the timer path.
    """
    argv = sys.argv[1:] if argv is None else argv
    if "--stamp-fm-deploy-clock" in argv:
        _stamp_fm_deploy_clock()
        return 0
    host = host if host is not None else WatchdogHost(repo_dir=REPO_DIR, log=log)
    if "--report" in argv:
        rc = report(host)
        supervision.report([FM_TIER], host, sys.stdout)
        print(f"{FUSED_MEMORY_UNIT} recon-busy: {_fused_memory_recon_busy_verdict()}")
        print_unit_parity(REPO_DIR, log)
        print_triage_status(REPO_DIR, log)
        return rc
    supervision.liveness_pass(FLEET_TIER, host)
    supervision.liveness_pass(FM_TIER, host)
    supervision.staleness_pass(FLEET_TIER, host)
    supervision.staleness_pass(FM_TIER, host)
    unit_parity_pass(REPO_DIR, log)
    triage_watchdog_pass(REPO_DIR, log, uv_bin=watchdog_uv_bin())
    return 0


if __name__ == "__main__":
    sys.exit(_cli())
