"""B4's literal acceptance signal: exactly ONE born-at-L2 record on disk.

The bulk of the watchdog's tests live in tests/scripts/test_dashboard_watchdog.py,
which runs in the ``scripts/`` verify lane (``uv run --project shared pytest
tests/scripts/``).  That environment is stdlib-only — ``shared`` does not depend
on ``escalation`` — so those tests can only assert the SHAPE of the argv the
watchdog builds.

An argv-shape assertion is not the acceptance criterion.  ``escalation submit``
stamps ``level=2`` directly, bypassing the escalation server's severity
chokepoint, and therefore enforces its own boundary: ``--severity`` restricted
to BORN_AT_L2_SEVERITIES via argparse choices, and an ``--agent-role`` rejected
unless it carries a ``harness-``/``orchestrator-`` sentinel prefix.  A watchdog
whose argv looks plausible but trips either check would go quiet at the restart
ceiling with NOBODY TOLD — the worst of both behaviours, and precisely the
failure this file exists to catch.

This directory can import ``escalation`` (dashboard/pyproject.toml already
declares it as a workspace dependency), so here the watchdog runs on its
production host, ``watchdog_host()``, with only the Runner and the environment
injected: the Runner dispatches the page's ``uv run ... escalation submit``
argv into the REAL ``escalation.submit.main()`` against a tmp queue dir, and
the assertions are made on the resulting ``esc-*.json`` record.
"""

from __future__ import annotations

import importlib.util
import json
import pathlib
import socket
import types
from collections.abc import Iterator, Sequence
from typing import NamedTuple

import pytest
from escalation.models import BORN_AT_L2_SEVERITIES

pytestmark = pytest.mark.medium

REPO_ROOT = pathlib.Path(__file__).parents[2]
WATCHDOG_PATH = REPO_ROOT / "scripts" / "dashboard-watchdog.py"


def _load_watchdog() -> types.ModuleType:
    """Load scripts/dashboard-watchdog.py by path (hyphenated, so unimportable by name)."""
    spec = importlib.util.spec_from_file_location("dashboard_watchdog", WATCHDOG_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _RunResult(NamedTuple):
    """The fields scripts/_systemd.py::RunResult carries, which this lane does not import."""

    rc: int | None
    stdout: str
    stderr: str
    failure: str | None


class _StormHarness:
    """A Runner that dispatches the page into the real writer and records every systemctl verb.

    * ``systemd-cat``            — swallowed (journal logging).
    * ``systemctl is-enabled``   — rc 0: the dashboard unit is enabled.
    * ``systemctl show``         — rc 0 with nothing printed: no known
                                   instance, so no tick is inside the grace.
    * ``systemctl ... <verb>``   — RECORDED, never executed. Nothing in a test
                                   may actuate the developer's real dashboard.
    * anything else              — the ``uv run ... escalation submit ...``
                                   invocation: the argv from ``submit`` on is
                                   handed to escalation.submit.main(), so the
                                   record is produced by production code.
    """

    def __init__(self) -> None:
        self.actuations: list[list[str]] = []
        self.submit_rcs: list[int] = []

    @property
    def restarts(self) -> list[list[str]]:
        return [a for a in self.actuations if "restart" in a]

    def run(self, argv: Sequence[str], timeout: float, *, stdin: str | None = None):
        from escalation.submit import main as submit_main

        argv_list = list(argv)
        if argv_list[0] == "systemd-cat":
            return _RunResult(0, "", "", None)
        if argv_list[:2] == ["systemctl", "--user"]:
            if argv_list[2] not in ("is-enabled", "show"):
                self.actuations.append(argv_list)
            return _RunResult(0, "", "", None)
        assert "submit" in argv_list, f"unrecognised subprocess argv: {argv_list}"
        rc = submit_main(argv_list[argv_list.index("submit") :])
        self.submit_rcs.append(rc)
        return _RunResult(rc, "", "", None)


class _Storm:
    def __init__(self, mod: types.ModuleType, harness: _StormHarness, state_path: pathlib.Path) -> None:
        self.mod = mod
        self.harness = harness
        self.environ = {"DASHBOARD_WATCHDOG_STATE": str(state_path)}

    def host(self):
        return self.mod.watchdog_host(run=self.harness.run, environ=self.environ)

    def failing_ticks(self, n: int) -> None:
        for _ in range(n):
            assert self.mod.main(host=self.host()) == 0

    @property
    def escape_open(self) -> bool:
        state = self.host().read_state(self.mod.DASHBOARD_TIER)
        return state.units[self.mod.DASHBOARD_UNIT].escape_open


@pytest.fixture()
def storm(monkeypatch, tmp_path) -> Iterator[_Storm]:
    """The watchdog on its production host, probing a refused loopback port, with state and queue dir in tmp_path.

    The port stays bound but not listening for the whole test, so no other
    process on the host can take it and answer the probe. scripts/ goes on
    sys.path, as it is at sys.path[0] when ExecStart runs the watchdog directly.
    """
    monkeypatch.syspath_prepend(str(REPO_ROOT / "scripts"))
    monkeypatch.setenv("DASHBOARD_WATCHDOG_QUEUE_DIR", str(tmp_path / "escalations"))
    for knob in ("DASHBOARD_WATCHDOG_FAIL_STREAK", "DASHBOARD_WATCHDOG_MAX_RESTARTS"):
        monkeypatch.delenv(knob, raising=False)
    with socket.socket() as refused:
        refused.bind(("127.0.0.1", 0))
        monkeypatch.setenv(
            "DASHBOARD_WATCHDOG_PROBE_URL",
            f"http://127.0.0.1:{refused.getsockname()[1]}/api/health",
        )
        yield _Storm(_load_watchdog(), _StormHarness(), tmp_path / "wd" / "state.json")


def _queue_records(queue_dir: pathlib.Path) -> list[dict]:
    return [
        json.loads(p.read_text(encoding="utf-8"))
        for p in sorted(queue_dir.glob("esc-*.json"))
    ]


def _ticks_to_trip(mod: types.ModuleType) -> int:
    """MAX_RESTARTS full streaks exhaust the allowance; the next completed streak trips the ceiling."""
    return mod.FAIL_STREAK * (mod.MAX_RESTARTS + 1)


def test_storm_files_exactly_one_born_at_l2_record(tmp_path, storm):
    """The acceptance signal, end to end through the real writer.

    A full storm — enough failing ticks to exhaust MAX_RESTARTS and then run
    well past the ceiling — must leave exactly ONE record in the queue dir.
    """
    ticks = _ticks_to_trip(storm.mod) + 30
    storm.failing_ticks(ticks)

    records = _queue_records(tmp_path / "escalations")

    assert len(records) == 1, (
        f"expected exactly one born-at-L2 record, found {len(records)} after "
        f"{ticks} failing ticks: {[r.get('id') for r in records]}"
    )
    assert storm.harness.submit_rcs == [0], (
        "escalation submit rejected the watchdog's argv at its argparse "
        f"boundary (return codes: {storm.harness.submit_rcs}) — the ceiling would trip "
        "with nobody told"
    )


def test_the_record_is_a_real_born_at_l2_escalation(tmp_path, storm):
    """level == 2, an accepted severity, pending, and correctly attributed.

    ``level`` is the field that actually routes this to a human: submit.py
    stamps it directly because the server's chokepoint is bypassed. A record
    written at any other level would sit in the queue as an ordinary L0 and
    wait for a steward that never comes.
    """
    storm.failing_ticks(_ticks_to_trip(storm.mod))

    (record,) = _queue_records(tmp_path / "escalations")

    assert record["level"] == 2
    assert record["severity"] in BORN_AT_L2_SEVERITIES
    assert record["status"] == "pending"
    assert record["task_id"] == "dashboard-watchdog-restart-ceiling"
    assert record["agent_role"] == "harness-dashboard-watchdog"
    assert record["category"] == "infra_issue"
    assert record["summary"].strip()
    assert storm.mod.DASHBOARD_UNIT in record["summary"]


def test_no_restarts_after_the_ceiling_is_reached(storm):
    """INV-4. Past the ceiling the watchdog stops actuating until the episode ends.

    Restarts are capped at MAX_RESTARTS no matter how long the outage runs.
    The 2026-07-30 incident was the absence of exactly this bound: 192
    restarts in 3 hours, each one adding downtime to a service that was never
    going to be repaired by restarting.
    """
    storm.failing_ticks(_ticks_to_trip(storm.mod) + 60)

    assert len(storm.harness.restarts) == storm.mod.MAX_RESTARTS, (
        f"expected at most MAX_RESTARTS={storm.mod.MAX_RESTARTS} restarts, "
        f"got {len(storm.harness.restarts)}"
    )
    assert storm.escape_open is True


def test_the_escalation_is_filed_before_the_ceiling_silences_the_watchdog(tmp_path, storm):
    """Ordering matters: the L2 must exist by the time actuation stops.

    If the episode opened and the submit then failed or was skipped, the
    watchdog would fall silent on a dead dashboard with no record anywhere —
    the failure mode the storm escape is supposed to eliminate.
    """
    storm.failing_ticks(_ticks_to_trip(storm.mod))

    assert len(_queue_records(tmp_path / "escalations")) == 1
    assert storm.escape_open is True

    restarts_at_trip = len(storm.harness.restarts)
    storm.failing_ticks(20)

    assert len(storm.harness.restarts) == restarts_at_trip, "actuated after the trip"
    assert len(_queue_records(tmp_path / "escalations")) == 1, "re-filed while open"
