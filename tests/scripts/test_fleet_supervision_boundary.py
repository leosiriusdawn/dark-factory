"""Boundary tests for fleet supervision: the seams between the redeploy sweep, the watchdog and the config.

Row 23 (C2 x C4) runs a real restart-all-orchestrators.sh sweep and one real
watchdog tick against it, across processes. The sweep holds the kernel sweep
lock and writes the lease through the real fleet_coordination CLI; the tick is
FLEET_TIER's liveness pass then its staleness pass, in the timer's order, on a
real WatchdogHost whose systemctl and ss calls reach the fakes below on PATH.

Row 24 (C5) holds the watched-path facts W1-W5 and W7 on the committed tree,
one test per W row: the closure table, both on-merge coordinators' defaults,
the watchdog's rows, and the fused-memory coordinator's interval and switch.
"""
from __future__ import annotations

import json
import os
import pathlib
import subprocess
import time
import types
from collections.abc import Callable, Mapping
from typing import NamedTuple

import _supervision as supervision
import pytest
import yaml
from _watchdog_host import WatchdogHost
from drain_check import heartbeat_path
from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig
from shared.fleet_coordination import (
    FM_ON_MERGE_MIN_INTERVAL_SECS,
    WATCH_CLOSURE,
    Lease,
    Tier,
    read_leases,
)
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT
from systemd_doubles import recording_journal
from watch_closure_derivation import closure_drift

from df_pytest_isolation import assert_synthetic_units, run_in_new_session_until, synthetic_unit

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).parents[2]
RESTART_ALL_SCRIPT = REPO_ROOT / "scripts" / "restart-all-orchestrators.sh"
DF_CONFIG_PATH = REPO_ROOT / "dark-factory-orchestrator.yaml"

# Answers both callers from one state file and appends every call, with its
# session id, to the ledger. The sweep's calls carry the sweep's session id,
# which is the sweep's own pid because it was spawned as a session leader.
FAKE_SYSTEMCTL_SRC = r'''#!/usr/bin/env python3
import json, os, sys, time

state = json.load(open(os.environ["FAKE_FLEET_STATE"]))
args = [a for a in sys.argv[1:] if a != "--user"]
with open(state["ledger"], "a") as ledger:
    ledger.write(json.dumps({"argv": ["systemctl", *args], "sid": os.getsid(0)}) + "\n")
verb, rest = args[0], args[1:]
units = state["units"]


def positional(argv):
    names, skip = [], False
    for arg in argv:
        if skip:
            skip = False
        elif arg == "-p":
            skip = True
        elif not arg.startswith("-"):
            names.append(arg)
    return names


if verb == "list-units":
    for unit in units:
        print(f"{unit} loaded active running fake orchestrator")
elif verb == "list-unit-files":
    for unit in units:
        print(f"{unit.removesuffix('.service')}.socket enabled enabled")
elif verb == "show":
    (target,) = positional(rest)
    if target.endswith(".socket"):
        port = units[target.removesuffix(".socket") + ".service"]["port"]
        print(f"Listen=127.0.0.1:{port} (Stream)")
    else:
        unit = units[target]
        print(f"MainPID={unit['main_pid']}")
        print("ActiveState=active")
        print(f"ActiveEnterTimestamp=@{state['started_epoch']}")
        print("ActiveEnterTimestampMonotonic=1")
        print("NRestarts=0")
        print("Result=success")
        print("LoadState=loaded")
        print("ExecMainStartTimestampMonotonic=1")
        print(f"ExecMainStartTimestamp=@{state['started_epoch']}")
elif verb == "is-enabled":
    sys.exit(0)
elif verb == "is-active":
    print("active")
elif verb == "restart":
    with open(state["marker"], "a") as marker:
        marker.write(f"restarting {rest[-1]}\n")
    deadline = time.monotonic() + state["restart_block_secs"]
    while not os.path.exists(state["release"]) and time.monotonic() < deadline:
        time.sleep(0.05)
else:
    sys.exit(1)
'''

FAKE_SS_SRC = r'''#!/usr/bin/env python3
import json, os, sys

state = json.load(open(os.environ["FAKE_FLEET_STATE"]))
port = int(sys.argv[-1].rpartition(":")[2])
print("State  Recv-Q Send-Q Local Address:Port Peer Address:Port")
if port in state["listening"]:
    print(f"LISTEN 0      4096   127.0.0.1:{port}    0.0.0.0:*")
'''

FAKE_SYSTEMD_RUN_SRC = r'''#!/usr/bin/env python3
import json, os, sys

state = json.load(open(os.environ["FAKE_FLEET_STATE"]))
with open(state["ledger"], "a") as ledger:
    ledger.write(json.dumps({"argv": ["systemd-run", *sys.argv[1:]], "sid": os.getsid(0)}) + "\n")
sys.exit(1)
'''

_SWEEP_MUST_NOT_HANG_SECS = 90
_RESTART_BLOCK_SECS = 30


def _install(bin_dir: pathlib.Path, name: str, source: str) -> None:
    path = bin_dir / name
    path.write_text(source)
    path.chmod(0o755)


def _git_repo_with_one_commit(repo: pathlib.Path) -> pathlib.Path:
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=boundary", "-c", "user.email=boundary@invalid",
         "commit", "-q", "--allow-empty", "-m", "init"],
        check=True,
    )
    return repo


class _Call(NamedTuple):
    argv: tuple[str, ...]
    sid: int


def _ledger(path: pathlib.Path) -> list[_Call]:
    if not path.exists():
        return []
    rows = (json.loads(line) for line in path.read_text().splitlines())
    return [_Call(tuple(row["argv"]), row["sid"]) for row in rows]


class _Tick(NamedTuple):
    leases: Mapping[Tier, Lease]
    units: tuple[supervision.UnitDecision, ...]
    staleness: supervision.TierDecision


class TestRow23SweepAndTick:
    """A live sweep restarting A: one watchdog tick skips A, probes B, and the staleness pass defers to the sweep."""

    def test_one_tick_defers_to_the_live_sweep_and_probes_only_the_unit_it_does_not_name(
        self,
        tmp_path: pathlib.Path,
        monkeypatch: pytest.MonkeyPatch,
        load_orchestrator_watchdog: Callable[[], types.ModuleType],
    ) -> None:
        swept, probed = synthetic_unit("swept"), synthetic_unit("unswept")
        assert_synthetic_units(
            [swept, probed],
            where="tests/scripts/test_fleet_supervision_boundary.py::TestRow23SweepAndTick",
        )
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        _install(bin_dir, "systemctl", FAKE_SYSTEMCTL_SRC)
        _install(bin_dir, "ss", FAKE_SS_SRC)
        _install(bin_dir, "systemd-run", FAKE_SYSTEMD_RUN_SRC)
        fleet_dir = tmp_path / "fleet"
        fleet_dir.mkdir()
        ledger, marker = tmp_path / "ledger.jsonl", tmp_path / "marker"
        state_path = tmp_path / "fake-state.json"
        state_path.write_text(json.dumps({
            "ledger": str(ledger),
            "marker": str(marker),
            "release": str(tmp_path / "never-released"),
            "restart_block_secs": _RESTART_BLOCK_SECS,
            "started_epoch": int(time.time()) - 86400,
            "units": {
                swept: {"port": 18101, "main_pid": 4101},
                probed: {"port": 18102, "main_pid": 4102},
            },
            "listening": [18101, 18102],
        }))
        heartbeat_path(fleet_dir, probed).write_text(json.dumps({"ts_epoch": time.time()}))

        env = {
            **os.environ,
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "FAKE_FLEET_STATE": str(state_path),
            "ORCH_FLEET_LEASE": str(tmp_path / "lease.json"),
            "ORCH_FLEET_DIR": str(fleet_dir),
            "ORCH_FLEET_DEPLOY_CLOCK": str(tmp_path / "absent-deploy-clock.json"),
            "ORCH_WATCHDOG_STATE": str(tmp_path / "watchdog-state.json"),
            "ORCH_CRASH_LOOP_QUEUE_DIR": str(tmp_path / "queue"),
            "ORCH_WATCHDOG_UV_BIN": str(tmp_path / "no-such-uv"),
            "RESTART_VERIFY_TIMEOUT": "5",
        }
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        watchdog = load_orchestrator_watchdog()
        journal: list[str] = []
        host = WatchdogHost(
            repo_dir=str(_git_repo_with_one_commit(tmp_path / "repo")),
            log=recording_journal(journal),
            environ=env,
            queue_dir=str(tmp_path / "queue"),
            uv_bin=str(tmp_path / "no-such-uv"),
        )
        ticks: list[_Tick] = []

        def tick_once_the_sweep_restarts_the_swept_unit() -> bool:
            if not marker.exists() or f"restarting {swept}" not in marker.read_text():
                return False
            leases = read_leases(env, log=journal.append)
            units = supervision.liveness_pass(watchdog.FLEET_TIER, host)
            ticks.append(_Tick(leases, units, supervision.staleness_pass(watchdog.FLEET_TIER, host)))
            return True

        outcome = run_in_new_session_until(
            ["bash", str(RESTART_ALL_SCRIPT), "--only", swept],
            condition=tick_once_the_sweep_restarts_the_swept_unit,
            timeout=_SWEEP_MUST_NOT_HANG_SECS,
            env=env,
        )

        assert outcome.stopped_on_condition, (
            f"the sweep ended before it restarted {swept}: rc={outcome.completed.returncode} "
            f"stdout={outcome.completed.stdout!r} stderr={outcome.completed.stderr!r}"
        )
        (tick,) = ticks
        calls = _ledger(ledger)
        sweep_sids = {call.sid for call in calls if call.argv[1:2] == ("restart",)}
        assert len(sweep_sids) == 1, calls
        (sweep_pid,) = sweep_sids
        assert sweep_pid != os.getsid(0)

        lease = tick.leases[Tier.ORCHESTRATOR_FLEET]
        assert (lease.pid, lease.current_units) == (sweep_pid, (swept,))

        decisions = {decision.unit: decision for decision in tick.units}
        assert set(decisions) == {swept, probed}
        assert (decisions[swept].kind, decisions[swept].gate) == (
            supervision.UnitOutcome.LEASED, supervision.Gate.LEASE,
        )
        assert decisions[probed].kind is supervision.UnitOutcome.HEALTHY, decisions[probed]
        leased_lines = [line for line in journal if f"{swept} leased at gate lease" in line]
        assert len(leased_lines) == 1, journal
        assert "orchestrator-fleet lease" in leased_lines[0]
        assert f"pid {sweep_pid}" in leased_lines[0]

        staleness = tick.staleness
        assert staleness.kind is supervision.StalenessOutcome.LEASED, staleness
        in_flight = [line for line in journal if "a restart is in flight" in line]
        assert len(in_flight) == 1, journal
        assert f"pid {sweep_pid}" in in_flight[0] and swept in in_flight[0]

        watchdog_calls = [call.argv for call in calls if call.sid != sweep_pid]
        assert watchdog_calls, "the tick made no systemctl call through the fakes on PATH"
        assert not [argv for argv in watchdog_calls if argv[1:2] in (("restart",), ("reset-failed",))]
        assert not [call for call in calls if call.argv[0] == "systemd-run"]


def _field_default(name: str) -> object:
    return OrchestratorConfig.model_fields[name].get_default(call_default_factory=True)


def _committed_df_config() -> dict[str, object]:
    return yaml.safe_load(DF_CONFIG_PATH.read_text(encoding="utf-8"))


class TestRow24ClosureTable:
    """The watched-path facts on the committed tree; a failure names its W row."""

    pytestmark = [pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]

    def test_w1_each_closure_row_is_exactly_the_members_its_tier_loads(self) -> None:
        problems = closure_drift(REPO_ROOT)
        assert not problems, (
            "W1: WATCH_CLOSURE must list, per tier, the src/ and pyproject.toml of exactly the "
            "workspace members that tier's process loads, plus the root uv.lock:\n"
            + "\n".join(problems)
        )

    def test_w2_the_orchestrator_coordinator_watches_its_closure_row(
        self, root_config: OrchestratorConfig
    ) -> None:
        row = list(WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET])

        assert _field_default("orchestrator_restart_watch_prefixes") == row
        assert "orchestrator_restart_watch_prefixes" not in _committed_df_config()
        assert root_config.orchestrator_restart_watch_prefixes == row

    def test_w3_the_fused_memory_coordinator_watches_its_closure_row(
        self, root_config: OrchestratorConfig
    ) -> None:
        row = list(WATCH_CLOSURE[Tier.FUSED_MEMORY])

        assert _field_default("fused_memory_restart_watch_prefixes") == row
        assert "fused_memory_restart_watch_prefixes" not in _committed_df_config()
        assert root_config.fused_memory_restart_watch_prefixes == row

    def test_w4_the_backstop_watches_what_the_on_merge_coordinators_watch(
        self,
        root_config: OrchestratorConfig,
        load_orchestrator_watchdog: Callable[[], types.ModuleType],
    ) -> None:
        watchdog = load_orchestrator_watchdog()
        fleet, fm = watchdog.FLEET_TIER.staleness, watchdog.FM_TIER.staleness

        assert fleet.watched_paths == WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET]
        assert fleet.removal_waiver.watched_paths == WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET]
        assert fm.watched_paths == WATCH_CLOSURE[Tier.FUSED_MEMORY]
        assert list(fleet.watched_paths) == root_config.orchestrator_restart_watch_prefixes
        assert list(fleet.removal_waiver.watched_paths) == root_config.orchestrator_restart_watch_prefixes
        assert list(fm.watched_paths) == root_config.fused_memory_restart_watch_prefixes

    def test_w5_the_fused_memory_restart_interval_is_its_constant_and_restart_only(self) -> None:
        assert _field_default("fused_memory_restart_min_interval_secs") == FM_ON_MERGE_MIN_INTERVAL_SECS
        assert "fused_memory_restart_min_interval_secs" not in RELOADABLE_FIELDS

    def test_w7_the_fused_memory_coordinator_is_off_by_default_and_on_in_dark_factory(
        self, root_config: OrchestratorConfig
    ) -> None:
        committed = _committed_df_config()

        assert _field_default("fused_memory_restart_on_merge_enabled") is False
        assert committed.get("fused_memory_restart_on_merge_enabled") is True
        assert root_config.fused_memory_restart_on_merge_enabled is True
