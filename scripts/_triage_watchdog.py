"""The orchestrator watchdog's write-triage rollout tier and its --report row (PRD write-triage-shadow η).

triage_watchdog_pass() runs on the watchdog's timer path, LAST, behind a clock
of its own. It reads each fleet heartbeat's raw renderer witness with a stdlib
mirror of orchestrator/src/orchestrator/fleet_heartbeat.py::renderer_verdict
minus the version comparison, hands the witnesses to
``scripts/fused-memory-triage.sh watch`` (a bounded subprocess), logs every
finding it prints, and, when that status says the audit is due, registers the
bounded fm-triage-audit.service transient unit. The verdict is fused-memory's:
``watch`` judges each version against ``triage_audit.renderer_version``, the
one copy of the required version.
It never restarts, resets or stamps a deploy clock, so it cannot influence a
restart decision. Operations: ``OPERATIONS.md`` §"Write-triage rollout
controller (PRD write-triage-shadow η)".

Inputs are injected: *repo_dir* is the checkout whose launcher runs and under
which this tier's clock and last outcome live, and *log* is the caller's
journal sink. Stdlib plus the stdlib shared leaves, like its importer, bound
through scripts/_checkout.py. The fleet directory is C1's HEARTBEAT_DIR
(shared/src/shared/fleet_coordination.py). It imports two flat siblings
downward: _watchdog_state (the clocks) and drain_check (the heartbeat
filename, so it has no second copy here).

Import-resolution contract, the same as scripts/_watchdog_dashboard_parity.py's:
this stays a flat sibling in scripts/, which a directly executed script finds
because its own directory is sys.path[0].
"""

from __future__ import annotations

import enum
import json
import math
import os
import re
import subprocess
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import _checkout as _checkout
from _watchdog_state import (
    LogSink,
    atomic_write_json,
    read_clock_epoch,
    read_json_state,
    stamp_clock,
    within_min_interval,
)
from drain_check import heartbeat_path
from shared.fleet_coordination import HEARTBEAT_DIR, resolve

TRIAGE_LAUNCHER_RELPATH = os.path.join("scripts", "fused-memory-triage.sh")

# The watch's OWN clock, independent of every deploy and restart clock the
# watchdog keeps. ORCH_TRIAGE_WATCH_CLOCK overrides it (triage_watch_clock_path).
TRIAGE_WATCH_CLOCK_RELPATH = os.path.join("data", "orchestrator", "last_triage_watch.json")
# The last watch's outcome, which the --report row reads instead of running anything.
TRIAGE_WATCH_LAST_RELPATH = os.path.join("data", "orchestrator", "last_triage_watch_outcome.json")

# The watch rewrites the renderer witness each time it runs, so
# triage_rollout.renderer_witness_expiry_seconds must outlive two of these plus
# a tick (pinned by tests/scripts/test_triage_watchdog.py). <=0 disables the
# throttle. Env-with-fallback: a typo must not crash the oneshot.
try:
    TRIAGE_WATCH_MIN_INTERVAL_SECS = int(os.environ["ORCH_TRIAGE_WATCH_MIN_INTERVAL_SECS"])
except (KeyError, ValueError):
    TRIAGE_WATCH_MIN_INTERVAL_SECS = 300

# One watch: a uv start, the fused-memory import and a few bounded store reads.
TRIAGE_WATCH_TIMEOUT_SECS = 120

AUDIT_UNIT = "fm-triage-audit.service"
# RuntimeMaxSec is the audit run's own deadline plus this, for uv start and the run lock.
AUDIT_RUNTIME_MARGIN_SECS = 300
REGISTRATION_TIMEOUT_SECS = 10

# The renderer the witness must show: orchestrator.agents.related_notes's RELATED_NOTES_KEY
# (pinned by the tests). Its required version is fused-memory's triage_audit.renderer_version.
RELATED_NOTES_RENDERER = "related_notes"
RENDERER_WITNESS_FIELD = "renderer_witness"
# A heartbeat not rewritten within this is UNREFRESHED, which holds promotion:
# a stale file of a decommissioned unit holds it until the file is removed.
try:
    FLEET_HEARTBEAT_MAX_AGE_SECS = int(os.environ["ORCH_TRIAGE_HEARTBEAT_MAX_AGE_SECS"])
except (KeyError, ValueError):
    FLEET_HEARTBEAT_MAX_AGE_SECS = 900

# What `watch` accepts as a unit name: an id, never text (its require_text_free rule).
_UNIT_NAME = re.compile(r"[A-Za-z0-9_.:+/@#\-]{1,128}")
_DRAIN_SUFFIX = ".drain.json"
_IN_FLIGHT_STATES = frozenset({"active", "activating", "deactivating", "reloading"})


class UnversionedWitness(enum.StrEnum):
    """A witness that carries no version: fused-memory's UNVERSIONED_WITNESSES, by value (pinned by the tests)."""

    ABSENT = "absent"
    UNREFRESHED = "unrefreshed"
    MALFORMED = "malformed"


def renderer_witness(
    payload: Mapping[str, Any], *, renderer: str, refreshed_after: float,
) -> int | UnversionedWitness:
    """The version of *renderer* that *payload*, written at or after *refreshed_after*, names, or why it names none.

    The producer's rule minus its version comparison, which is fused-memory's.
    A negative version, which ``watch`` refuses at its boundary, is MALFORMED
    here (the producer calls it OUTDATED): either blocks promotion, and the
    watch still runs for every other unit.
    """
    ts_epoch = payload.get("ts_epoch")
    if isinstance(ts_epoch, bool) or not isinstance(ts_epoch, int | float):
        return UnversionedWitness.MALFORMED
    if ts_epoch < refreshed_after:
        return UnversionedWitness.UNREFRESHED
    witness = payload.get(RENDERER_WITNESS_FIELD)
    if witness is None:
        return UnversionedWitness.ABSENT
    if not isinstance(witness, Mapping):
        return UnversionedWitness.MALFORMED
    if renderer not in witness:
        return UnversionedWitness.ABSENT
    version = witness[renderer]
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        return UnversionedWitness.MALFORMED
    return version


def triage_watch_clock_path(repo_dir: str) -> str:
    """Return the watch clock's path: ORCH_TRIAGE_WATCH_CLOCK, else under *repo_dir*."""
    return os.environ.get("ORCH_TRIAGE_WATCH_CLOCK", os.path.join(repo_dir, TRIAGE_WATCH_CLOCK_RELPATH))


def fleet_renderer_witnesses(fleet_dir: Path, now: float, log: LogSink) -> dict[str, int | UnversionedWitness] | None:
    """Each fleet unit's raw renderer witness, by unit; None when a unit's name cannot be handed to ``watch``.

    None fails closed: no witness is sent, so the stored one goes stale and
    holds promotion. An unreadable heartbeat is MALFORMED.
    """
    witnesses: dict[str, int | UnversionedWitness] = {}
    if not fleet_dir.is_dir():
        return witnesses
    for path in sorted(fleet_dir.glob("*.json")):
        if path.name.endswith(_DRAIN_SUFFIX):
            continue
        unit = path.name.removesuffix(".json")
        if not _UNIT_NAME.fullmatch(unit) or heartbeat_path(fleet_dir, unit) != path:
            log(f"write-triage watch: fleet heartbeat {path.name!r} names no unit watch can carry; sending no renderer witness")
            return None
        try:
            payload = json.loads(path.read_text())
        except (OSError, ValueError):
            payload = None
        if not isinstance(payload, dict):
            witnesses[unit] = UnversionedWitness.MALFORMED
            continue
        witnesses[unit] = renderer_witness(
            payload, renderer=RELATED_NOTES_RENDERER, refreshed_after=now - FLEET_HEARTBEAT_MAX_AGE_SECS,
        )
    return witnesses


def _launcher_env(repo_dir: str, uv_bin: str) -> dict[str, str]:
    return {**os.environ, "REPO": repo_dir, "UV_BIN": uv_bin}


def _describe(findings: list[Any]) -> str:
    words = []
    for finding in findings:
        if not isinstance(finding, Mapping):
            words.append(repr(finding))
            continue
        subject = finding.get("subject")
        words.append(
            f"{finding.get('severity')} {finding.get('finding')}" + (f" ({subject})" if subject else "")
        )
    return ", ".join(words) or "none"


def _unit_active(unit: str, log: LogSink) -> bool:
    """True iff systemd reports *unit* in flight; any probe error reads as not, so the caller says something."""
    try:
        result = subprocess.run(
            ["systemctl", "--user", "is-active", unit],
            check=False, timeout=5, capture_output=True, text=True,
        )
        return (result.stdout or "").strip() in _IN_FLIGHT_STATES
    except Exception as exc:
        log(f"is-active probe for {unit} could not complete ({exc!r})")
        return False


def register_audit_unit(repo_dir: str, log: LogSink, *, uv_bin: str, deadline_seconds: float) -> None:
    """Register the bounded, non-overlapping audit run as a transient unit; never raises.

    The fixed unit name is the overlap guard (as the watchdog's fm redeploy
    unit is), and the audit's own run lock is the second one. A refused
    registration while the unit is in flight is one no-op line.
    """
    runtime = int(math.ceil(deadline_seconds)) + AUDIT_RUNTIME_MARGIN_SECS
    argv = [
        "systemd-run", "--user", "--collect", "--no-block",
        f"--unit={AUDIT_UNIT}",
        f"--property=RuntimeMaxSec={runtime}",
        f"--setenv=REPO={repo_dir}",
        f"--setenv=UV_BIN={uv_bin}",
        os.path.join(repo_dir, TRIAGE_LAUNCHER_RELPATH), "audit",
    ]
    try:
        result = subprocess.run(argv, check=False, timeout=REGISTRATION_TIMEOUT_SECS, capture_output=True, text=True)
    except (OSError, subprocess.SubprocessError) as exc:
        log(f"systemd-run registration of {AUDIT_UNIT} failed: {exc!r}")
        return
    banner = (result.stderr or "").strip()
    if result.returncode == 0:
        log(f"registered {AUDIT_UNIT} (RuntimeMaxSec={runtime})" + (f": {banner}" if banner else ""))
        return
    if _unit_active(AUDIT_UNIT, log):
        log(f"{AUDIT_UNIT} is already in flight; this pass's registration is a no-op")
        return
    log(f"systemd-run registration of {AUDIT_UNIT} failed with exit {result.returncode}: {banner or '<no stderr captured>'}")


def _watch(repo_dir: str, log: LogSink, uv_bin: str) -> dict[str, Any] | None:
    """Run the launcher's ``watch`` with the fleet's renderer witnesses; its JSON record, or None after one log line."""
    launcher = os.path.join(repo_dir, TRIAGE_LAUNCHER_RELPATH)
    if not os.access(launcher, os.X_OK):
        log(f"write-triage watch: launcher {TRIAGE_LAUNCHER_RELPATH} is missing or not executable under {repo_dir}")
        return None
    witnesses = fleet_renderer_witnesses(resolve(HEARTBEAT_DIR), time.time(), log)
    argv = [launcher, "watch"]
    for unit, witness in sorted((witnesses or {}).items()):
        argv += ["--renderer", f"{unit}={witness if isinstance(witness, int) else witness.value}"]
    try:
        result = subprocess.run(
            argv, capture_output=True, text=True, check=False, timeout=TRIAGE_WATCH_TIMEOUT_SECS,
            env=_launcher_env(repo_dir, uv_bin),
        )
    except subprocess.TimeoutExpired:
        log(f"write-triage watch: timed out after {TRIAGE_WATCH_TIMEOUT_SECS}s")
        return None
    try:
        record = json.loads(result.stdout or "")
    except ValueError:
        log(f"write-triage watch: exit {result.returncode} with no JSON record: {(result.stderr or '').strip()[-300:]}")
        return None
    if not isinstance(record, dict) or not isinstance(record.get("findings"), list):
        log(f"write-triage watch: exit {result.returncode} with a malformed record")
        return None
    record["exit_code"] = result.returncode
    return record


def triage_watchdog_pass(repo_dir: str, log: LogSink, *, uv_bin: str) -> None:
    """Run the rollout's watch at most once per min-interval, log its findings, and schedule a due audit.

    The clock is stamped on ATTEMPT, so a persistently broken watch is retried
    once per interval rather than on every tick. Never raises: an unexpected
    failure is one log line, so it cannot abort the tick.
    """
    try:
        clock = triage_watch_clock_path(repo_dir)
        if within_min_interval(
            TRIAGE_WATCH_MIN_INTERVAL_SECS, lambda: read_clock_epoch(clock, "triage watch clock", log),
        ):
            return
        stamp_clock(clock, log)
        record = _watch(repo_dir, log, uv_bin)
        if record is None:
            return
        log(f"write-triage watch: phase {record.get('phase') or 'none'}: {_describe(record['findings'])}")
        atomic_write_json(os.path.join(repo_dir, TRIAGE_WATCH_LAST_RELPATH), {
            "ts": int(time.time()),
            "epoch_id": record.get("epoch_id"),
            "phase": record.get("phase"),
            "findings": record["findings"],
            "audit_due": record.get("audit_due") is True,
            "exit_code": record["exit_code"],
        }, log)
        deadline = record.get("audit_deadline_seconds")
        if record.get("audit_due") is True:
            if isinstance(deadline, bool) or not isinstance(deadline, int | float) or deadline <= 0:
                log(f"write-triage watch: audit due but its deadline {deadline!r} is unusable; not scheduled")
                return
            register_audit_unit(repo_dir, log, uv_bin=uv_bin, deadline_seconds=float(deadline))
    except Exception as exc:
        log(f"write-triage watch pass error: {exc!r}")


def print_triage_status(repo_dir: str, log: LogSink) -> None:
    """Print the write-triage row for ``--report`` from the last watch's recorded outcome.

    Read-only: it runs nothing and writes no clock, so --report never shifts
    the timer path's cadence. Informational only; it never alters report()'s
    exit code.
    """
    try:
        last = read_json_state(os.path.join(repo_dir, TRIAGE_WATCH_LAST_RELPATH), log)
        if not isinstance(last, dict) or not isinstance(last.get("findings"), list):
            print(f"write-triage rollout: unknown (no watch recorded) | LAUNCHER: {TRIAGE_LAUNCHER_RELPATH}")
            return
        ts = last.get("ts")
        age = f"{int(time.time() - ts)}s ago" if isinstance(ts, int | float) and not isinstance(ts, bool) else "unknown"
        print(
            f"write-triage rollout: {last.get('phase') or 'no epoch'} | FINDINGS: {_describe(last['findings'])}"
            f" | AUDIT DUE: {last.get('audit_due') is True} | LAST WATCH: {age}"
        )
    except Exception as exc:
        log(f"watchdog error printing the write-triage row: {exc}")
        print("write-triage rollout: unknown")
