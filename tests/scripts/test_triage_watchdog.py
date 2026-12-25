"""Tests for scripts/_triage_watchdog.py, the watchdog's write-triage rollout tier (PRD write-triage-shadow η).

No live systemd and no fused-memory process: subprocess.run is faked in every
pass test, and each one hands the tier tmp_path as its repo_dir, so the clock
and the last-outcome file it writes live under tmp_path by construction. The
fleet heartbeat directory is ORCH_FLEET_DIR, pointed at tmp_path. The launcher
tests run the real scripts/fused-memory-triage.sh with a fake uv on PATH.

The module is imported by name, so ``triage`` is the sys.modules instance: the
same object scripts/orchestrator-watchdog.py's from-import binds.
"""

import importlib.util
import json
import os
import pathlib
import stat
import subprocess
import time
import types
import urllib.request

import _triage_watchdog as triage
import pytest
from fake_watchdog_host import FakeHost, offline_urlopen
from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.triage_rollout_status import (
    UNVERSIONED_WITNESSES,
    renderer_verdict_of,
)
from fused_memory.maintenance.triage_rollout_status import RendererVerdict as StatusRendererVerdict
from orchestrator.agents.related_notes import RELATED_NOTES_KEY
from orchestrator.fleet_heartbeat import RendererWitnessVerdict
from orchestrator.fleet_heartbeat import renderer_verdict as producer_verdict
from shared.fleet_coordination import FLEET_DEPLOY_CLOCK
from systemd_doubles import recording_journal

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO_ROOT = pathlib.Path(__file__).parents[2]
WATCHDOG_PATH = REPO_ROOT / "scripts" / "orchestrator-watchdog.py"
LAUNCHER_PATH = REPO_ROOT / "scripts" / "fused-memory-triage.sh"
UV_BIN = "/opt/fake/uv"


@pytest.fixture(autouse=True)
def _isolated(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> pathlib.Path:
    """No ambient clock override, and an empty fleet dir under tmp_path."""
    monkeypatch.delenv("ORCH_TRIAGE_WATCH_CLOCK", raising=False)
    fleet = tmp_path / "fleet"
    fleet.mkdir()
    monkeypatch.setenv("ORCH_FLEET_DIR", str(fleet))
    return fleet


def _load_watchdog() -> types.ModuleType:
    spec = importlib.util.spec_from_file_location("orchestrator_watchdog", WATCHDOG_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _repo(tmp_path: pathlib.Path) -> pathlib.Path:
    """A repo_dir holding an executable launcher stand-in, so the tier finds one to run."""
    repo = tmp_path / "repo"
    launcher = repo / triage.TRIAGE_LAUNCHER_RELPATH
    launcher.parent.mkdir(parents=True)
    launcher.write_text("#!/bin/sh\nexit 0\n")
    launcher.chmod(0o755)
    return repo


def _watch_output(**fields: object) -> str:
    record = {
        "status_version": 1,
        "epoch_id": None,
        "phase": None,
        "findings": [{"finding": "inert", "severity": "notice", "subject": None}],
        "audit_due": False,
        "audit_deadline_seconds": 7200.0,
        **fields,
    }
    return json.dumps(record)


class FakeRun:
    """A subprocess.run stand-in: records each argv and env and answers by the command it was asked."""

    def __init__(
        self,
        *,
        watch: object = None,
        systemd_run_rc: int = 0,
        is_active: str = "inactive",
    ) -> None:
        self.calls: list[list[str]] = []
        self.envs: list[dict[str, str] | None] = []
        self.timeouts: list[object] = []
        self.watch = _watch_output() if watch is None else watch
        self.systemd_run_rc = systemd_run_rc
        self.is_active = is_active

    def __call__(self, argv, **kwargs) -> subprocess.CompletedProcess:
        argv = [str(part) for part in argv]
        self.calls.append(argv)
        self.envs.append(kwargs.get("env"))
        self.timeouts.append(kwargs.get("timeout"))
        if argv[0] == "systemd-run":
            return subprocess.CompletedProcess(argv, self.systemd_run_rc, "", "Unit already loaded")
        if argv[0] == "systemctl":
            return subprocess.CompletedProcess(argv, 0, f"{self.is_active}\n", "")
        if isinstance(self.watch, BaseException):
            raise self.watch
        return subprocess.CompletedProcess(argv, 0, self.watch, "")

    def watch_argvs(self) -> list[list[str]]:
        return [argv for argv in self.calls if argv[-1:] != ["audit"] and argv[0] not in ("systemd-run", "systemctl")]


def _install(monkeypatch: pytest.MonkeyPatch, fake: FakeRun) -> FakeRun:
    monkeypatch.setattr(subprocess, "run", fake)
    return fake


def _pass(repo: pathlib.Path, logged: list[str]) -> None:
    triage.triage_watchdog_pass(str(repo), logged.append, uv_bin=UV_BIN)


def _heartbeat(fleet: pathlib.Path, unit: str, payload: object) -> None:
    (fleet / f"{unit}.json").write_text(payload if isinstance(payload, str) else json.dumps(payload))


# ---------------------------------------------------------------------------
# (a) its own clock
# ---------------------------------------------------------------------------


def test_the_pass_is_gated_by_its_own_clock_stamped_on_attempt(monkeypatch, tmp_path):
    repo = _repo(tmp_path)
    fake = _install(monkeypatch, FakeRun())
    logged: list[str] = []

    _pass(repo, logged)
    clock = pathlib.Path(triage.triage_watch_clock_path(str(repo)))
    assert clock == repo / "data" / "orchestrator" / "last_triage_watch.json"
    assert json.loads(clock.read_text())["ts"] > 0
    assert len(fake.watch_argvs()) == 1

    _pass(repo, logged)
    assert len(fake.watch_argvs()) == 1, "a second pass inside the interval runs nothing"

    clock.write_text(json.dumps({"ts": int(time.time()) - triage.TRIAGE_WATCH_MIN_INTERVAL_SECS - 1}))
    _pass(repo, logged)
    assert len(fake.watch_argvs()) == 2


def test_the_clock_is_stamped_even_when_the_watch_fails(monkeypatch, tmp_path):
    repo = _repo(tmp_path)
    _install(monkeypatch, FakeRun(watch=OSError("exec failed")))

    _pass(repo, [])

    assert pathlib.Path(triage.triage_watch_clock_path(str(repo))).exists()


def test_the_default_interval_is_five_minutes():
    if "ORCH_TRIAGE_WATCH_MIN_INTERVAL_SECS" in os.environ:
        pytest.skip("the interval is overridden in this environment")
    assert triage.TRIAGE_WATCH_MIN_INTERVAL_SECS == 300


def test_the_renderer_witness_outlives_two_watch_intervals():
    """The RENDERERS beat is rewritten once per watch; a fresh witness must survive the gap between watches."""
    expiry = TriageRolloutConfig().renderer_witness_expiry_seconds
    # The watch runs on the 60 s watchdog tick behind its own interval: one interval plus a tick between beats.
    assert expiry >= 2 * (triage.TRIAGE_WATCH_MIN_INTERVAL_SECS + 60)


# ---------------------------------------------------------------------------
# (b) renderer verdicts from the fleet heartbeats
# ---------------------------------------------------------------------------

NOW = 1_800_000_000.0
AFTER = NOW - 900

PAYLOADS = {
    "current": {"ts_epoch": NOW, "renderer_witness": {"related_notes": 1}},
    "newer": {"ts_epoch": NOW, "renderer_witness": {"related_notes": 2}},
    "absent_field": {"ts_epoch": NOW},
    "absent_renderer": {"ts_epoch": NOW, "renderer_witness": {"other": 1}},
    "outdated": {"ts_epoch": NOW, "renderer_witness": {"related_notes": 0}},
    "unrefreshed": {"ts_epoch": AFTER - 1, "renderer_witness": {"related_notes": 1}},
    "malformed_ts": {"ts_epoch": "yesterday", "renderer_witness": {"related_notes": 1}},
    "bool_ts": {"ts_epoch": True, "renderer_witness": {"related_notes": 1}},
    "malformed_witness": {"ts_epoch": NOW, "renderer_witness": ["related_notes"]},
    "bool_version": {"ts_epoch": NOW, "renderer_witness": {"related_notes": True}},
    "text_version": {"ts_epoch": NOW, "renderer_witness": {"related_notes": "1"}},
}


def _as_watch_parses_it(witness: int | triage.UnversionedWitness) -> int | StatusRendererVerdict:
    """*witness* as it crosses the argv boundary into ``watch``: a version, or an unversioned witness by value."""
    return witness if isinstance(witness, int) else StatusRendererVerdict(witness.value)


@pytest.mark.parametrize("required_version", [1, 2])
@pytest.mark.parametrize("name", sorted(PAYLOADS))
def test_the_watchdogs_witness_judged_by_fused_memory_is_the_producers_verdict(name, required_version):
    """The watchdog's witness rule composed with fused-memory's judgement is the producer's rule, at any version."""
    witness = triage.renderer_witness(PAYLOADS[name], renderer="related_notes", refreshed_after=AFTER)

    judged = renderer_verdict_of(_as_watch_parses_it(witness), required_version)
    produced = producer_verdict(
        PAYLOADS[name], renderer="related_notes", required_version=required_version, refreshed_after=AFTER,
    )

    assert judged.value == produced.value


def test_the_verdict_vocabularies_are_one():
    """The watchdog's unversioned outcomes are fused-memory's, and fused-memory's verdicts are the producer's."""
    assert {witness.value for witness in triage.UnversionedWitness} == {
        verdict.value for verdict in UNVERSIONED_WITNESSES
    }
    assert {verdict.value for verdict in StatusRendererVerdict} == {
        verdict.value for verdict in RendererWitnessVerdict
    }


def test_the_witnessed_renderer_is_the_related_notes_renderer():
    assert triage.RELATED_NOTES_RENDERER == RELATED_NOTES_KEY


def test_each_fleet_heartbeat_becomes_one_renderer_argument(monkeypatch, tmp_path, _isolated):
    fleet = _isolated
    now = time.time()
    _heartbeat(fleet, "orchestrator-a.service", {"ts_epoch": now, "renderer_witness": {"related_notes": 1}})
    _heartbeat(fleet, "orchestrator-b.service", {"ts_epoch": now})
    _heartbeat(fleet, "orchestrator-c.service", "{not json")
    _heartbeat(fleet, "orchestrator-d.service", {"ts_epoch": now - 3600, "renderer_witness": {"related_notes": 1}})
    (fleet / "orchestrator-a.service.drain.json").write_text(json.dumps({"requested_ts": 1}))
    repo = _repo(tmp_path)
    fake = _install(monkeypatch, FakeRun())

    _pass(repo, [])

    [argv] = fake.watch_argvs()
    assert argv[:2] == [str(repo / triage.TRIAGE_LAUNCHER_RELPATH), "watch"]
    pairs = [argv[index + 1] for index, part in enumerate(argv) if part == "--renderer"]
    assert sorted(pairs) == [
        "orchestrator-a.service=1",
        "orchestrator-b.service=absent",
        "orchestrator-c.service=malformed",
        "orchestrator-d.service=unrefreshed",
    ]
    [timeout] = [t for argv_, t in zip(fake.calls, fake.timeouts, strict=True) if argv_ == argv]
    assert isinstance(timeout, int | float) and timeout > 0, "the watch is bounded"
    [env] = [e for argv_, e in zip(fake.calls, fake.envs, strict=True) if argv_ == argv]
    assert env is not None and env["UV_BIN"] == UV_BIN and env["REPO"] == str(repo)


def test_a_unit_name_watch_cannot_carry_sends_no_renderer_witness(monkeypatch, tmp_path, _isolated):
    """Failing closed: with any unit unrepresentable, no witness is sent, so the stale beat holds promotion."""
    fleet = _isolated
    now = time.time()
    _heartbeat(fleet, "orchestrator-a.service", {"ts_epoch": now, "renderer_witness": {"related_notes": 1}})
    _heartbeat(fleet, "odd unit name", {"ts_epoch": now, "renderer_witness": {"related_notes": 1}})
    repo = _repo(tmp_path)
    fake = _install(monkeypatch, FakeRun())
    logged: list[str] = []

    _pass(repo, logged)

    [argv] = fake.watch_argvs()
    assert "--renderer" not in argv
    assert any("odd unit name" in line for line in logged), logged


# ---------------------------------------------------------------------------
# (c) findings and the audit unit
# ---------------------------------------------------------------------------


def test_every_finding_is_logged(monkeypatch, tmp_path):
    repo = _repo(tmp_path)
    findings = [
        {"finding": "worker_stale", "severity": "alert", "subject": None},
        {"finding": "renderer_blocked", "severity": "notice", "subject": "orchestrator-b.service"},
    ]
    _install(monkeypatch, FakeRun(watch=_watch_output(findings=findings, phase="shadow")))
    logged: list[str] = []

    _pass(repo, logged)

    text = "\n".join(logged)
    assert "worker_stale" in text and "renderer_blocked" in text and "orchestrator-b.service" in text


def test_an_audit_due_registers_the_bounded_transient_unit(monkeypatch, tmp_path):
    repo = _repo(tmp_path)
    fake = _install(monkeypatch, FakeRun(watch=_watch_output(audit_due=True, audit_deadline_seconds=1800.0)))
    logged: list[str] = []

    _pass(repo, logged)

    [registration] = [argv for argv in fake.calls if argv[0] == "systemd-run"]
    assert registration[:4] == ["systemd-run", "--user", "--collect", "--no-block"]
    assert f"--unit={triage.AUDIT_UNIT}" in registration
    assert triage.AUDIT_UNIT == "fm-triage-audit.service"
    runtime = 1800 + triage.AUDIT_RUNTIME_MARGIN_SECS
    assert f"--property=RuntimeMaxSec={runtime}" in registration
    assert registration[-2:] == [str(repo / triage.TRIAGE_LAUNCHER_RELPATH), "audit"]
    assert f"--setenv=UV_BIN={UV_BIN}" in registration


def test_no_audit_unit_while_the_audit_is_not_due(monkeypatch, tmp_path):
    repo = _repo(tmp_path)
    fake = _install(monkeypatch, FakeRun(watch=_watch_output(audit_due=False)))

    _pass(repo, [])

    assert not [argv for argv in fake.calls if argv[0] == "systemd-run"]


def test_a_failed_registration_while_the_unit_runs_is_one_no_op_line(monkeypatch, tmp_path):
    repo = _repo(tmp_path)
    fake = _install(monkeypatch, FakeRun(watch=_watch_output(audit_due=True), systemd_run_rc=1, is_active="active"))
    logged: list[str] = []

    _pass(repo, logged)

    overlap = [line for line in logged if triage.AUDIT_UNIT in line]
    assert len(overlap) == 1 and "no-op" in overlap[0], logged
    assert ["systemctl", "--user", "is-active", triage.AUDIT_UNIT] in fake.calls


def test_a_failed_registration_with_no_unit_running_is_reported_as_a_failure(monkeypatch, tmp_path):
    repo = _repo(tmp_path)
    _install(monkeypatch, FakeRun(watch=_watch_output(audit_due=True), systemd_run_rc=1, is_active="inactive"))
    logged: list[str] = []

    _pass(repo, logged)

    [line] = [line for line in logged if triage.AUDIT_UNIT in line]
    assert "failed" in line and "no-op" not in line


# ---------------------------------------------------------------------------
# (d) never raises
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "watch",
    [
        subprocess.TimeoutExpired(cmd="watch", timeout=1),
        "not json at all",
        json.dumps(["a", "list"]),
        json.dumps({"findings": "not a list"}),
        RuntimeError("boom"),
    ],
    ids=["timeout", "malformed", "not-an-object", "no-findings", "raise"],
)
def test_a_broken_watch_is_one_log_line_and_never_raises(monkeypatch, tmp_path, watch):
    repo = _repo(tmp_path)
    fake = _install(monkeypatch, FakeRun(watch=watch))
    logged: list[str] = []

    _pass(repo, logged)

    assert len(logged) == 1, logged
    assert not [argv for argv in fake.calls if argv[0] == "systemd-run"]


def test_a_missing_launcher_is_one_log_line(monkeypatch, tmp_path):
    repo = tmp_path / "bare-repo"
    repo.mkdir()
    fake = _install(monkeypatch, FakeRun())
    logged: list[str] = []

    _pass(repo, logged)

    assert fake.calls == []
    assert len(logged) == 1 and triage.TRIAGE_LAUNCHER_RELPATH in logged[0]


def test_an_unexpected_failure_inside_the_pass_is_logged(monkeypatch, tmp_path):
    repo = _repo(tmp_path)

    def boom(*_args, **_kwargs):
        raise RuntimeError("clock exploded")

    monkeypatch.setattr(triage, "stamp_clock", boom)
    logged: list[str] = []

    _pass(repo, logged)

    assert any("clock exploded" in line for line in logged), logged


# ---------------------------------------------------------------------------
# (e) never a restart, a reset or a deploy-clock stamp
# ---------------------------------------------------------------------------


def test_the_pass_runs_only_the_watch_the_audit_unit_and_the_overlap_probe(monkeypatch, tmp_path, _isolated):
    _heartbeat(_isolated, "orchestrator-a.service", {"ts_epoch": time.time()})
    repo = _repo(tmp_path)
    fake = _install(monkeypatch, FakeRun(watch=_watch_output(audit_due=True), systemd_run_rc=1, is_active="active"))

    _pass(repo, [])

    launcher = str(repo / triage.TRIAGE_LAUNCHER_RELPATH)
    for argv in fake.calls:
        assert argv[0] in (launcher, "systemd-run", "systemctl"), argv
        assert not any(word in part for part in argv for word in ("restart", "reset-failed", "stamp")), argv
        if argv[0] == "systemctl":
            assert argv[1:3] == ["--user", "is-active"], argv
        if argv[0] == launcher:
            assert argv[1] == "watch", argv
        if argv[0] == "systemd-run":
            assert argv[-1] == "audit", argv


# ---------------------------------------------------------------------------
# (f) the --report row is read-only
# ---------------------------------------------------------------------------


def test_print_triage_status_runs_nothing_and_writes_no_clock(monkeypatch, tmp_path, capsys):
    repo = _repo(tmp_path)
    _install(monkeypatch, FakeRun(watch=_watch_output(phase="shadow", epoch_id="epoch-1")))
    _pass(repo, [])
    clock = pathlib.Path(triage.triage_watch_clock_path(str(repo)))
    before = clock.read_bytes()
    capsys.readouterr()
    fake = _install(monkeypatch, FakeRun())

    triage.print_triage_status(str(repo), lambda _line: None)

    assert fake.calls == [], "the row runs no subprocess"
    assert clock.read_bytes() == before, "the row never writes the clock"
    row = capsys.readouterr().out
    assert row.startswith("write-triage rollout:") and "shadow" in row and "inert" in row


def test_print_triage_status_with_no_watch_recorded_says_so(tmp_path, capsys):
    triage.print_triage_status(str(tmp_path), lambda _line: None)

    row = capsys.readouterr().out
    assert row.startswith("write-triage rollout:") and "unknown" in row
    assert not (tmp_path / "data").exists()


# ---------------------------------------------------------------------------
# (g) wiring into orchestrator-watchdog.py
# ---------------------------------------------------------------------------

def test_cli_runs_the_triage_pass_last_on_the_timer_path(monkeypatch):
    """The supervision passes run on the injected host first, so no subprocess runs outside it."""
    wdog = _load_watchdog()
    monkeypatch.setattr(
        subprocess, "run", lambda argv, *_a, **_k: pytest.fail(f"a pass ran {argv} outside the host")
    )
    monkeypatch.setattr(wdog, "log", recording_journal([]))
    host = FakeHost()
    monkeypatch.setattr(
        wdog, "unit_parity_pass", lambda *_: host.calls.append(("unit_parity_pass", ()))
    )
    triage_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    def record(*args: object, **kwargs: object) -> None:
        host.calls.append(("triage_watchdog_pass", ()))
        triage_calls.append((args, kwargs))

    monkeypatch.setattr(wdog, "triage_watchdog_pass", record)

    assert wdog._cli([], host=host) == 0

    names = [name for name, _args in host.calls]
    assert names[-2:] == ["unit_parity_pass", "triage_watchdog_pass"]
    before_observers = host.calls[: names.index("unit_parity_pass")]
    assert ("read_clock", (FLEET_DEPLOY_CLOCK,)) in before_observers, (
        "the fleet staleness pass ran before the observers"
    )
    assert triage_calls == [((wdog.REPO_DIR, wdog.log), {"uv_bin": wdog.watchdog_uv_bin()})]


@pytest.mark.parametrize("report_rc", [0, 1])
def test_cli_report_prints_the_triage_row_and_keeps_reports_exit_code(monkeypatch, report_rc):
    wdog = _load_watchdog()
    order: list[str] = []
    monkeypatch.setattr(wdog, "report", lambda _host: report_rc)
    monkeypatch.setattr(urllib.request, "urlopen", offline_urlopen)
    monkeypatch.setattr(wdog, "print_unit_parity", lambda *_: order.append("print_unit_parity"))
    row_args: list[tuple[object, ...]] = []

    def row(*args: object) -> None:
        order.append("print_triage_status")
        row_args.append(args)

    monkeypatch.setattr(wdog, "print_triage_status", row)
    monkeypatch.setattr(
        wdog, "triage_watchdog_pass", lambda *_a, **_k: pytest.fail("the triage pass must not run under --report"),
    )

    assert wdog._cli(["--report"], host=FakeHost()) == report_rc
    assert order == ["print_unit_parity", "print_triage_status"]
    assert row_args == [(wdog.REPO_DIR, wdog.log)]


# ---------------------------------------------------------------------------
# The launcher
# ---------------------------------------------------------------------------


def _fake_uv(bin_dir: pathlib.Path, record: pathlib.Path) -> None:
    """A uv on PATH that writes its argv and CONFIG_PATH to *record* as JSON."""
    bin_dir.mkdir(parents=True, exist_ok=True)
    uv = bin_dir / "uv"
    uv.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        f"open({str(record)!r}, 'w').write(json.dumps({{'argv': sys.argv[1:], "
        "'config_path': os.environ.get('CONFIG_PATH')}))\n"
    )
    uv.chmod(uv.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _launch(tmp_path: pathlib.Path, *args: str, **env: str) -> tuple[subprocess.CompletedProcess, dict | None]:
    record = tmp_path / "uv-call.json"
    _fake_uv(tmp_path / "bin", record)
    repo = tmp_path / "checkout"
    repo.mkdir(exist_ok=True)
    child_env = {
        key: value for key, value in os.environ.items()
        if key not in ("UV_BIN", "CONFIG_PATH", "REPO", "VIRTUAL_ENV")
    }
    child_env.update({"PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin", "REPO": str(repo), "HOME": str(tmp_path), **env})
    result = subprocess.run(
        ["bash", str(LAUNCHER_PATH), *args], env=child_env, capture_output=True, text=True, timeout=60,
    )
    return result, json.loads(record.read_text()) if record.exists() else None


def test_the_launcher_is_executable():
    assert os.access(LAUNCHER_PATH, os.X_OK)


def test_audit_execs_the_audit_run(tmp_path):
    result, call = _launch(tmp_path, "audit")

    assert result.returncode == 0, result.stderr
    fm = tmp_path / "checkout" / "fused-memory"
    assert call == {
        "argv": ["run", "--no-sync", "--project", str(fm), "python", str(fm / "scripts" / "triage_audit.py"), "run"],
        "config_path": str(fm / "config" / "config.yaml"),
    }


def test_watch_execs_the_rollout_watch_with_its_arguments(tmp_path):
    result, call = _launch(tmp_path, "watch", "--renderer", "orchestrator-a.service=1", CONFIG_PATH="/etc/fm.yaml")

    assert result.returncode == 0, result.stderr
    fm = tmp_path / "checkout" / "fused-memory"
    assert call == {
        "argv": [
            "run", "--no-sync", "--project", str(fm), "python", str(fm / "scripts" / "triage_rollout.py"),
            "watch", "--renderer", "orchestrator-a.service=1",
        ],
        "config_path": "/etc/fm.yaml",
    }


@pytest.mark.parametrize("args", [(), ("status",), ("stop", "--epoch", "e1"), ("rearm",)])
def test_any_other_verb_exits_64_and_runs_nothing(tmp_path, args):
    result, call = _launch(tmp_path, *args)

    assert result.returncode == 64
    assert call is None
