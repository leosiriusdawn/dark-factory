"""WatchdogHost: the real Host scripts/_supervision.py's passes run on.

systemd and every child process go through one injected Runner; state, clock,
heartbeat and lease paths resolve through shared.fleet_coordination against one
injected environment; every line goes to the injected journal. The TierState
file's JSON shape (schema 1) is defined here and nowhere else, as is the
pre-engine dashboard watchdog body it also reads.
"""
from __future__ import annotations

import math
import os
import time
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence

import _checkout as _checkout
from _supervision import Page, RemovalProbe, StaticUnits, TierSpec, TierState, UnitState
from _systemd import JournalLog, Runner, Systemd, default_runner
from _watchdog_crash_loop import (
    CRASH_LOOP_SUBMIT_TIMEOUT_SECS,
    UnitRestartHistory,
    crash_loop_queue_dir,
    watchdog_uv_bin,
)
from _watchdog_state import atomic_write_json, read_clock_epoch, read_json_state
from _watched_module_removals import removals_since
from drain_check import _read_heartbeat, heartbeat_path
from shared.fleet_coordination import (
    HEARTBEAT_DIR,
    FleetFile,
    LeaseReading,
    Tier,
    classify,
    resolve,
)

STATE_SCHEMA = 1
SS_TIMEOUT_SECS = 5
GIT_LOG_TIMEOUT_SECS = 5


def listen_row_has_port(stdout: str, port: int) -> bool:
    """Whether an ``ss -ltn`` LISTEN row has a field whose last ``:``-component is exactly *port*.

    Column-independent, so the Netid-prefixed and the iproute2-6.1 layouts
    both parse, and :81020 or :48102 never match 8102.
    """
    for line in stdout.splitlines():
        if "LISTEN" not in line:
            continue
        for column in line.split():
            _, colon, tail = column.rpartition(":")
            if colon and tail.isdecimal() and int(tail) == port:
                return True
    return False


class StateFormatError(ValueError):
    pass


def _number(raw: object, name: str) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        raise StateFormatError(f"{name} is {raw!r}, not a finite number")
    try:
        value = float(raw)
    except OverflowError:
        raise StateFormatError(f"{name} is an integer too large for a float") from None
    if not math.isfinite(value):
        raise StateFormatError(f"{name} is {raw!r}, not a finite number")
    return value


def _count(raw: object, name: str) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
        raise StateFormatError(f"{name} is {raw!r}, not a non-negative integer")
    return raw


def _epochs(raw: object, name: str) -> dict[str, float]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise StateFormatError(f"{name} is {raw!r}, not an object")
    epochs: dict[str, float] = {}
    for key, value in raw.items():
        epoch = _number(value, f"{name}[{key!r}]")
        if epoch is not None:
            epochs[str(key)] = epoch
    return epochs


def _epoch_list(raw: object, name: str) -> tuple[float, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise StateFormatError(f"{name} is {raw!r}, not a list")
    epochs: list[float] = []
    for index, item in enumerate(raw):
        epoch = _number(item, f"{name}[{index}]")
        if epoch is None:
            raise StateFormatError(f"{name}[{index}] is null, not a finite number")
        epochs.append(epoch)
    return tuple(epochs)


def _flag(raw: object, name: str) -> bool:
    if raw is None:
        return False
    if not isinstance(raw, bool):
        raise StateFormatError(f"{name} is {raw!r}, not a bool")
    return raw


def _sample(raw: object, name: str) -> tuple[int, int]:
    if not isinstance(raw, list) or len(raw) != 2:
        raise StateFormatError(f"{name} is {raw!r}, not an [epoch, count] pair")
    epoch, count = _count(raw[0], f"{name}[0]"), _count(raw[1], f"{name}[1]")
    if epoch is None or count is None:
        raise StateFormatError(f"{name} is {raw!r}, not an [epoch, count] pair")
    return epoch, count


def _history_from_json(raw: object, name: str) -> UnitRestartHistory:
    if raw is None:
        return UnitRestartHistory()
    if not isinstance(raw, dict):
        raise StateFormatError(f"{name} is {raw!r}, not an object")
    samples = raw.get("samples", [])
    if not isinstance(samples, list):
        raise StateFormatError(f"{name}.samples is {samples!r}, not a list")
    paged = raw.get("start_limit_paged", False)
    if not isinstance(paged, bool):
        raise StateFormatError(f"{name}.start_limit_paged is {paged!r}, not a bool")
    return UnitRestartHistory(
        samples=tuple(
            _sample(sample, f"{name}.samples[{index}]") for index, sample in enumerate(samples)
        ),
        sampling_since=_count(raw.get("sampling_since"), f"{name}.sampling_since"),
        last_escalation_epoch=_count(
            raw.get("last_escalation_epoch"), f"{name}.last_escalation_epoch"
        ),
        start_limit_paged=paged,
    )


def _history_to_json(history: UnitRestartHistory) -> dict[str, object]:
    return {
        "samples": [list(sample) for sample in history.samples],
        "sampling_since": history.sampling_since,
        "last_escalation_epoch": history.last_escalation_epoch,
        "start_limit_paged": history.start_limit_paged,
    }


def _unit_from_json(unit: str, raw: object) -> UnitState:
    if not isinstance(raw, dict):
        raise StateFormatError(f"unit {unit!r} is {raw!r}, not an object")
    return UnitState(
        streak=_count(raw.get("streak"), f"{unit}.streak") or 0,
        streak_instance=_count(raw.get("streak_instance"), f"{unit}.streak_instance"),
        streak_updated=_number(raw.get("streak_updated"), f"{unit}.streak_updated"),
        last_revive=_number(raw.get("last_revive"), f"{unit}.last_revive"),
        quiet_logged=_epochs(raw.get("quiet_logged"), f"{unit}.quiet_logged"),
        restart_history=_history_from_json(
            raw.get("restart_history"), f"{unit}.restart_history"
        ),
        revive_epochs=_epoch_list(raw.get("revive_epochs"), f"{unit}.revive_epochs"),
        escape_open=_flag(raw.get("escape_open"), f"{unit}.escape_open"),
        last_page=_epochs(raw.get("last_page"), f"{unit}.last_page"),
        heartbeat_streak=_count(raw.get("heartbeat_streak"), f"{unit}.heartbeat_streak") or 0,
    )


def state_from_json(body: Mapping[str, object]) -> TierState:
    """Decode a schema-1 body; raises StateFormatError for anything else."""
    if body.get("schema") != STATE_SCHEMA:
        raise StateFormatError(f"schema is {body.get('schema')!r}, not {STATE_SCHEMA}")
    units = body.get("units", {})
    if not isinstance(units, dict):
        raise StateFormatError(f"units is {units!r}, not an object")
    return TierState(
        units={str(unit): _unit_from_json(str(unit), raw) for unit, raw in units.items()},
        last_page=_epochs(body.get("last_page"), "last_page"),
        quiet_logged=_epochs(body.get("quiet_logged"), "quiet_logged"),
    )


def state_to_json(state: TierState) -> dict[str, object]:
    return {
        "schema": STATE_SCHEMA,
        "units": {
            unit: {
                "streak": entry.streak,
                "streak_instance": entry.streak_instance,
                "streak_updated": entry.streak_updated,
                "last_revive": entry.last_revive,
                "quiet_logged": dict(entry.quiet_logged),
                "restart_history": _history_to_json(entry.restart_history),
                "revive_epochs": list(entry.revive_epochs),
                "escape_open": entry.escape_open,
                "last_page": dict(entry.last_page),
                "heartbeat_streak": entry.heartbeat_streak,
            }
            for unit, entry in state.units.items()
        },
        "last_page": dict(state.last_page),
        "quiet_logged": dict(state.quiet_logged),
    }


_PRE_ENGINE_DASHBOARD_KEYS = frozenset({"streak", "restarts", "ceiling_open", "last_escalation_epoch"})


def state_from_pre_engine_dashboard_json(body: Mapping[str, object], spec: TierSpec) -> TierState:
    """Decode the dashboard watchdog's pre-engine body as *spec*'s one unit's storm-escape state, dropping its streak."""
    unknown = sorted(set(body) - _PRE_ENGINE_DASHBOARD_KEYS)
    if unknown:
        raise StateFormatError(f"keys {unknown} are neither schema {STATE_SCHEMA} nor the pre-engine dashboard body")
    escape = spec.liveness.storm_escape if spec.liveness is not None else None
    if escape is None or not isinstance(spec.units, StaticUnits) or len(spec.units.units) != 1:
        raise StateFormatError(
            "the body has no schema key, and only a row with one static unit and a storm "
            "escape reads the pre-engine dashboard body"
        )
    _count(body.get("streak"), "streak")
    last_page = _number(body.get("last_escalation_epoch"), "last_escalation_epoch")
    if last_page is not None and last_page < 0:
        raise StateFormatError(f"last_escalation_epoch is {last_page!r}, not a non-negative epoch")
    entry = UnitState(
        revive_epochs=_epoch_list(body.get("restarts"), "restarts"),
        escape_open=_flag(body.get("ceiling_open"), "ceiling_open"),
        last_page={escape.page_sentinel: last_page} if last_page else {},
    )
    if entry == UnitState():
        return TierState.empty()
    return TierState(units={spec.units.units[0]: entry})


class _CollectedWarnings:
    def __init__(self) -> None:
        self.lines: list[str] = []

    def warning(self, msg: str) -> None:
        self.lines.append(msg)


class WatchdogHost:
    """The orchestrator watchdog's Host: systemd, ss, HTTP, git, the clocks, its state files and pages."""

    def __init__(
        self,
        *,
        repo_dir: str,
        log: JournalLog,
        run: Runner = default_runner,
        environ: Mapping[str, str] = os.environ,
        queue_dir: str | None = None,
        uv_bin: str | None = None,
    ) -> None:
        self._repo_dir = repo_dir
        self._journal = log
        self._run = run
        self._environ = environ
        self._queue_dir = queue_dir
        self._uv_bin = uv_bin
        self.systemd = Systemd(run=run, warn=log.warning)

    def log(self, line: str) -> None:
        self._journal(line)

    def warning(self, line: str) -> None:
        self._journal.warning(line)

    def now(self) -> float:
        return time.time()

    def monotonic(self) -> float:
        return time.clock_gettime(time.CLOCK_MONOTONIC)

    def port_listening(self, port: int) -> bool | None:
        """None when ss cannot answer, which the probe reads as up."""
        argv = ["ss", "-ltn", f"sport = :{port}"]
        result = self._run(argv, SS_TIMEOUT_SECS)
        if result.rc != 0:
            self._journal.warning(
                f"ss probe for port {port} could not answer (rc={result.rc}, "
                f"failure={result.failure}: {result.stderr.strip() or '<no stderr>'}); "
                "reading the port as up"
            )
            return None
        return listen_row_has_port(result.stdout, port)

    def http_status(self, url: str, timeout_secs: float) -> int | None:
        """The HTTP status *url* answered with, an error status included; None when nothing answered."""
        try:
            with urllib.request.urlopen(url, timeout=timeout_secs) as response:
                return response.status
        except urllib.error.HTTPError as exc:
            return exc.code
        except Exception as exc:
            self._journal.warning(f"{url} gave no HTTP response within {timeout_secs}s ({type(exc).__name__}: {exc})")
            return None

    def heartbeat_epoch(self, unit: str) -> float | None:
        """The ts_epoch of *unit*'s fleet heartbeat; None, journaling nothing, when the file is missing or unusable.

        The file is read by scripts/drain_check.py::_read_heartbeat, the drain
        gate's own reader, so the two never disagree about one file. The engine's
        bucketed WARNING is the one report of a missing heartbeat.
        """
        body = _read_heartbeat(heartbeat_path(resolve(HEARTBEAT_DIR, self._environ), unit))
        if body is None:
            return None
        try:
            return _number(body.get("ts_epoch"), "ts_epoch")
        except StateFormatError:
            return None

    def newest_commit_epoch(self, paths: Sequence[str]) -> int | None:
        """The committer epoch of HEAD's newest commit touching *paths*; None when none does or git fails."""
        argv = ["git", "-C", self._repo_dir, "log", "-1", "--format=%ct", "HEAD", "--", *paths]
        result = self._run(argv, GIT_LOG_TIMEOUT_SECS)
        stdout = result.stdout.strip()
        if result.rc != 0:
            self._journal.warning(
                f"{' '.join(argv)} failed (rc={result.rc}, failure={result.failure}: "
                f"{result.stderr.strip() or '<no stderr>'}); staleness undeterminable this tick"
            )
            return None
        return int(stdout) if stdout.isdecimal() else None

    def removed_modules_since(self, epoch: float, paths: Sequence[str]) -> RemovalProbe:
        """The watched modules HEAD's mainline removed since *epoch*; the probe's warnings are returned, not journaled."""
        warnings = _CollectedWarnings()
        removals = removals_since(self._repo_dir, epoch, paths, warnings, run=self._run)
        return RemovalProbe(removals, tuple(warnings.lines))

    def read_clock(self, file: FleetFile) -> float | None:
        path = resolve(file, self._environ)
        return read_clock_epoch(str(path), path.name, self._journal.warning)

    def _state_path(self, spec: TierSpec) -> str:
        return str(resolve(spec.state_file, self._environ))

    def read_state(self, spec: TierSpec) -> TierState:
        """The tier's state; a missing file is empty silently, an unusable one empty with one WARNING. Never writes."""
        path = self._state_path(spec)
        body = read_json_state(path, self._journal.warning)
        if body is None:
            return TierState.empty()
        try:
            if "schema" in body:
                return state_from_json(body)
            return state_from_pre_engine_dashboard_json(body, spec)
        except StateFormatError as exc:
            self._journal.warning(f"ignoring the {spec.name} supervision state at {path}: {exc}")
            return TierState.empty()

    def write_state(self, spec: TierSpec, state: TierState) -> bool:
        return atomic_write_json(self._state_path(spec), state_to_json(state), self._journal.warning)

    def lease_reading(self, tier: Tier) -> LeaseReading:
        return classify(tier, now=self.now(), environ=self._environ, log=self._journal.warning)

    def file_page(self, page: Page) -> bool:
        """Run ``escalation submit`` for *page*; True iff it exited 0."""
        argv = [
            self._uv_bin or watchdog_uv_bin(),
            "run",
            "--no-sync",
            "--project",
            os.path.join(self._repo_dir, "escalation"),
            "escalation",
            "submit",
            "--queue-dir",
            self._queue_dir or crash_loop_queue_dir(self._repo_dir),
            "--task", page.sentinel,
            "--severity", page.severity,
            "--category", page.category,
            "--summary", page.summary,
            "--detail", page.detail,
            "--agent-role", page.agent_role,
        ]
        result = self._run(argv, CRASH_LOOP_SUBMIT_TIMEOUT_SECS)
        if result.rc == 0:
            return True
        self._journal(
            f"page {page.sentinel} NOT filed: `escalation submit` exited {result.rc} "
            f"(failure={result.failure}): {result.stderr.strip()[:500]!r}"
        )
        return False
