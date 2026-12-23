"""Tests for install_laptop_merge_verify_trim.sh — drives the script via
subprocess against a fake reify source checkout and a fake "remote" home.

The host, the reify checkout and the worktree base come from a tmp verify-host
roster (the shape of scripts/tests/test_install_laptop_task_verify_lanes.py's
Scene), read by the real scripts/deploy/task_verify_lanes_roster.py. Its
worktree_dir is `trees`, not reify's default `.worktrees`, so a run that ignored
the roster would miss the merge-verify target.

Mirrors scripts/tests/test_enable_laptop_persistent_worktree.py's fake-ssh
pattern: the ssh shim records the host argument, drops it and runs the rest
through `bash -c` from $HOME, the way a real ssh login shell would, so the script's
real single-quoted-heredoc payloads run on this machine. systemctl, crontab,
findmnt and journalctl are shims on PATH that record calls and keep state in
temp files; this suite never touches a real host, crontab or user unit.
"""
from __future__ import annotations

import os
import subprocess
import sys
from itertools import zip_longest
from pathlib import Path

import pytest
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

SCRIPT = Path(__file__).parent.parent / "deploy" / "install_laptop_merge_verify_trim.sh"
UNIT = "reify-merge-verify-trim"
ROSTER_SSH_HOST = "box-alias"
WORKTREE_DIR = "trees"
LIB_REL = ".local/lib/reify-verify-host"

GOOD_TRIM = "#!/usr/bin/env bash\nset -euo pipefail\necho trimmed\n"
GOOD_GC = (
    "#!/usr/bin/env bash\n"
    'WORKTREE_DIR="${REIFY_WORKTREE_BASE:-$HOME/src/reify/.worktrees}"\n'
    'case "$wt" in *_merge-verify*) continue ;; esac\n'
)
GOOD_SERVICE = (
    "[Service]\nType=oneshot\n"
    "Environment=REIFY_WORKTREE_BASE=%h/src/reify/.worktrees\n"
    f"ExecStart=%h/{LIB_REL}/prune-unconsulted-target.sh --window-days 3"
    " --lock ${REIFY_WORKTREE_BASE}/_merge-verify.lock"
    " ${REIFY_WORKTREE_BASE}/_merge-verify/target/debug\n"
)
DROP_IN_REL = f"{UNIT}.service.d/worktree-base.conf"
GOOD_TIMER = "[Timer]\nOnCalendar=hourly\n[Install]\nWantedBy=timers.target\n"

# Mirrors tests/scripts/shell_sections.py::SIGPIPE_BULK_BYTES, where the measurements live; scripts/tests cannot import tests/scripts.
CRON_FILLER_BYTES = 262144

SHIMS = {
    "ssh": 'echo "$1" >>"$FAKE_STATE/ssh-hosts"\nshift\ncd "$HOME"\nexec bash -c "$*"\n',
    "systemctl": (
        'echo "$*" >>"$FAKE_STATE/systemctl.log"\n'
        'case "$*" in\n'
        '  "--user show-environment") [ -z "${FAKE_NO_BUS:-}" ] ;;\n'
        '  "--user enable --now "*) [ -n "${FAKE_ENABLE_NOOP:-}" ]'
        ' || touch "$FAKE_STATE/timer-enabled" ;;\n'
        '  "--user is-enabled "*) [ -f "$FAKE_STATE/timer-enabled" ] && echo enabled'
        ' || { echo disabled; exit 1; } ;;\n'
        '  "--user is-active "*) [ -f "$FAKE_STATE/timer-enabled" ] && echo active'
        ' || { echo inactive; exit 1; } ;;\n'
        '  "--user start "*) exit "${FAKE_START_RC:-0}" ;;\n'
        '  "--user show -p Result --value "*) echo "${FAKE_RESULT:-success}" ;;\n'
        '  *) exit 0 ;;\n'
        'esac\n'
    ),
    "crontab": (
        'if [ "$1" = "-l" ]; then\n'
        '  [ -z "${FAKE_CRONTAB_LIST_FAIL:-}" ]'
        ' || { echo "crontab: cannot open spool" >&2; exit 1; }\n'
        '  [ -f "$FAKE_STATE/crontab" ] || { echo "no crontab for leo" >&2; exit 1; }\n'
        '  cat "$FAKE_STATE/crontab"\n'
        'elif [ "$1" = "-" ]; then\n'
        '  if [ -n "${FAKE_CRONTAB_WRITE_NOOP:-}" ]; then cat >/dev/null;'
        ' else cat >"$FAKE_STATE/crontab"; fi\n'
        'fi\n'
    ),
    "findmnt": 'echo "${FAKE_MOUNT_OPTS:-rw,relatime}"\n',
    "journalctl": 'echo "fake journal for $*"\n',
}


def write_roster(tmp_path, remote_reify, worktree_dir=WORKTREE_DIR):
    roster = tmp_path / "verify-hosts.yaml"
    roster.write_text(f"""\
hosts:
  box:
    ssh_host: {ROSTER_SSH_HOST}
    df_checkout_path: {tmp_path}/remote-df
    projects:
      reify:
        git_remote: box
        config_path: {tmp_path}/remote-config/reify.yaml
        host_config: {{project_root: {remote_reify}, git: {{worktree_dir: '{worktree_dir}'}}}}
""")
    return roster


@pytest.fixture
def world(tmp_path):
    """Fake reify source checkout, roster, fake remote home + reify tree, shims."""
    source = tmp_path / "reify-src"
    for rel, text in {
        "scripts/prune-unconsulted-target.sh": GOOD_TRIM,
        "scripts/gc-worktree-targets.sh": GOOD_GC,
        f"deploy/systemd/{UNIT}.service": GOOD_SERVICE,
        f"deploy/systemd/{UNIT}.timer": GOOD_TIMER,
    }.items():
        path = source / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    (source / "scripts/prune-unconsulted-target.sh").chmod(0o755)

    remote_reify = tmp_path / "remote-reify"
    (remote_reify / WORKTREE_DIR / "_merge-verify/target").mkdir(parents=True)
    roster = write_roster(tmp_path, remote_reify)
    home = tmp_path / "home"
    home.mkdir()
    state = tmp_path / "state"
    state.mkdir()
    cron_old = remote_reify / "scripts/gc-worktree-targets.sh"
    (state / "crontab").write_text(
        f"0 */2 * * * {cron_old} >> /tmp/gc-worktree-targets.log 2>&1\n"
        "15 3 * * * /usr/bin/true\n"
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in SHIMS.items():
        shim = bin_dir / name
        shim.write_text("#!/usr/bin/env bash\n" + body)
        shim.chmod(0o755)
    return {
        "source": source, "remote_reify": remote_reify, "home": home, "roster": roster,
        "state": state, "bin": bin_dir, "cron_old": cron_old,
    }


def run(world, *args, **env_overrides):
    env = {
        **os.environ,
        "PATH": f"{world['bin']}{os.pathsep}{os.environ['PATH']}",
        "HOME": str(world["home"]),
        "XDG_CONFIG_HOME": str(world["home"] / ".config"),
        "SSH": str(world["bin"] / "ssh"),
        "ORCH_VERIFY_HOSTS_FILE": str(world["roster"]),
        "ROSTER_HOST": "box",
        "ROSTER_PROJECT": "reify",
        "VERIFY_HOST_PYTHON": sys.executable,
        "REIFY_SOURCE_ROOT": str(world["source"]),
        "BACKUP_LABEL": "testlabel",
        "FAKE_STATE": str(world["state"]),
        **env_overrides,
    }
    return subprocess.run(
        [str(SCRIPT), *args], env=env, capture_output=True, text=True, timeout=60,
    )


def lib(world):
    return world["home"] / LIB_REL


def unit_dir(world):
    return world["home"] / ".config/systemd/user"


def drop_in(world):
    return unit_dir(world) / DROP_IN_REL


def worktree_base(world):
    return world["remote_reify"] / WORKTREE_DIR


def gc_command(world):
    return f"REIFY_WORKTREE_BASE={worktree_base(world)} {lib(world)}/gc-worktree-targets.sh"


def default_gc_line(world):
    return f"0 */2 * * * {gc_command(world)} >> {lib(world)}/gc-worktree-targets.log 2>&1"


def cron_filler():
    entry = "15 3 * * * /usr/bin/true\n"
    return entry * (CRON_FILLER_BYTES // len(entry) + 1)


def differing_lines(actual, expected):
    """(line number, actual, expected) for each mismatch. pytest's own diff of two
    filler-sized texts runs past the per-test timeout instead of failing."""
    pairs = zip_longest(actual.splitlines(keepends=True), expected.splitlines(keepends=True))
    return [(n, a, e) for n, (a, e) in enumerate(pairs, 1) if a != e]


def ssh_hosts(world):
    log = world["state"] / "ssh-hosts"
    return log.read_text().splitlines() if log.exists() else []


SNAPSHOT_SKIPS = {"systemctl.log", "ssh-hosts"}


def snapshot(world):
    """Every path under the fake home and state, mapped to its bytes (None for a directory)."""
    return {
        path: None if path.is_dir() else path.read_bytes()
        for root in (world["home"], world["state"])
        for path in sorted(root.rglob("*"))
        if path.name not in SNAPSHOT_SKIPS
    }


def systemctl_calls(world):
    log = world["state"] / "systemctl.log"
    return log.read_text().splitlines() if log.exists() else []


def assert_nothing_installed(world):
    assert not (unit_dir(world) / f"{UNIT}.timer").exists()
    assert not (lib(world) / "prune-unconsulted-target.sh").exists()
    assert str(world["cron_old"]) in (world["state"] / "crontab").read_text()
    assert not any("enable" in c for c in systemctl_calls(world))


def test_apply_installs_repoints_cron_enables_and_runs_once(world):
    result = run(world)
    assert result.returncode == 0, result.stderr
    installed_trim = lib(world) / "prune-unconsulted-target.sh"
    assert installed_trim.read_text() == GOOD_TRIM
    assert os.access(installed_trim, os.X_OK)
    assert os.access(lib(world) / "gc-worktree-targets.sh", os.X_OK)
    assert (unit_dir(world) / f"{UNIT}.service").read_text() == GOOD_SERVICE
    assert (unit_dir(world) / f"{UNIT}.timer").read_text() == GOOD_TIMER
    assert not (lib(world) / ".staging").exists()

    crontab = (world["state"] / "crontab").read_text()
    assert f"0 */2 * * * {gc_command(world)} >> /tmp/gc-worktree-targets.log 2>&1" in crontab
    assert str(world["cron_old"]) not in crontab
    assert "15 3 * * * /usr/bin/true" in crontab
    assert str(world["cron_old"]) in (lib(world) / "crontab.bak-testlabel").read_text()

    calls = systemctl_calls(world)
    assert "--user daemon-reload" in calls
    assert f"--user enable --now {UNIT}.timer" in calls
    assert calls.index(f"--user enable --now {UNIT}.timer") < calls.index(f"--user start {UNIT}.service")


def test_every_ssh_call_goes_to_the_roster_ssh_host(world):
    result = run(world)
    assert result.returncode == 0, result.stderr
    hosts = ssh_hosts(world)
    assert hosts
    assert set(hosts) == {ROSTER_SSH_HOST}


@pytest.mark.parametrize("env", [{"ROSTER_HOST": "nobox"}, {"ROSTER_PROJECT": "other"}])
def test_a_host_or_project_missing_from_the_roster_refuses_before_ssh(world, env):
    result = run(world, **env)
    assert result.returncode == 1
    assert "cannot resolve" in result.stderr
    assert ssh_hosts(world) == []
    assert_nothing_installed(world)


def test_apply_repoints_a_crontab_longer_than_a_pipe_buffer(world):
    crontab_file = world["state"] / "crontab"
    seeded = crontab_file.read_text() + cron_filler()
    crontab_file.write_text(seeded)

    result = run(world)

    assert result.returncode == 0, result.stderr
    repointed = seeded.replace(str(world["cron_old"]), gc_command(world))
    assert differing_lines(crontab_file.read_text(), repointed) == []
    assert differing_lines((lib(world) / "crontab.bak-testlabel").read_text(), seeded) == []


def test_apply_leaves_an_already_repointed_long_crontab_alone(world):
    crontab_file = world["state"] / "crontab"
    seeded = (
        f"0 */2 * * * {gc_command(world)} >> /tmp/gc-worktree-targets.log 2>&1\n"
        + cron_filler()
    )
    crontab_file.write_text(seeded)

    result = run(world)

    assert result.returncode == 0, result.stderr
    assert differing_lines(crontab_file.read_text(), seeded) == []
    assert not (lib(world) / "crontab.bak-testlabel").exists()
    assert "already runs" in result.stdout


def test_second_apply_is_a_no_op_for_the_crontab(world):
    assert run(world).returncode == 0
    crontab_after_first = (world["state"] / "crontab").read_text()
    result = run(world)
    assert result.returncode == 0, result.stderr
    assert "already runs" in result.stdout
    assert (world["state"] / "crontab").read_text() == crontab_after_first


def test_apply_adds_the_worktree_base_to_an_already_repointed_line(world):
    crontab_file = world["state"] / "crontab"
    seeded = f"0 */2 * * * {lib(world)}/gc-worktree-targets.sh >> /tmp/x.log 2>&1\n"
    crontab_file.write_text(seeded)

    result = run(world)

    assert result.returncode == 0, result.stderr
    assert crontab_file.read_text() == f"0 */2 * * * {gc_command(world)} >> /tmp/x.log 2>&1\n"
    assert (lib(world) / "crontab.bak-testlabel").read_text() == seeded


def test_apply_replaces_a_stale_worktree_base_on_the_gc_line(world):
    crontab_file = world["state"] / "crontab"
    crontab_file.write_text(
        f"0 */2 * * * REIFY_WORKTREE_BASE=/old {lib(world)}/gc-worktree-targets.sh >> /tmp/x.log 2>&1\n"
    )

    result = run(world)

    assert result.returncode == 0, result.stderr
    crontab = crontab_file.read_text()
    assert crontab == f"0 */2 * * * {gc_command(world)} >> /tmp/x.log 2>&1\n"
    assert "/old" not in crontab


def test_apply_adds_the_gc_line_when_there_is_no_crontab(world):
    crontab_file = world["state"] / "crontab"
    crontab_file.unlink()

    result = run(world)

    assert result.returncode == 0, result.stderr
    assert crontab_file.read_text() == default_gc_line(world) + "\n"
    assert not (lib(world) / "crontab.bak-testlabel").exists()


def test_apply_appends_the_gc_line_to_a_crontab_without_one(world):
    crontab_file = world["state"] / "crontab"
    seeded = "15 3 * * * /usr/bin/true\n"
    crontab_file.write_text(seeded)

    result = run(world)

    assert result.returncode == 0, result.stderr
    assert crontab_file.read_text() == seeded + default_gc_line(world) + "\n"
    assert (lib(world) / "crontab.bak-testlabel").read_text() == seeded


def test_a_comment_naming_the_gc_script_is_left_alone(world):
    crontab_file = world["state"] / "crontab"
    comment = f"# 0 */2 * * * {world['cron_old']}\n"
    crontab_file.write_text(comment)

    result = run(world)

    assert result.returncode == 0, result.stderr
    assert crontab_file.read_text() == comment + default_gc_line(world) + "\n"


def test_check_before_apply_fails_and_changes_nothing(world):
    before = snapshot(world)

    result = run(world, "--check")

    assert result.returncode == 1
    out = result.stdout + result.stderr
    assert str(lib(world) / "prune-unconsulted-target.sh") in out
    assert str(drop_in(world)) in out
    assert f"{UNIT}.timer is-enabled" in out
    assert any("crontab" in line and gc_command(world) in line for line in out.splitlines())
    assert snapshot(world) == before


def test_check_after_apply_passes_and_changes_nothing(world):
    assert run(world).returncode == 0
    before = snapshot(world)

    result = run(world, "--check", BACKUP_LABEL="other")

    assert result.returncode == 0, result.stderr
    assert "check OK" in result.stdout
    assert snapshot(world) == before


def _change_source_trim(world):
    (world["source"] / "scripts/prune-unconsulted-target.sh").write_text(GOOD_TRIM + "echo v2\n")


def _rewrite_drop_in(world):
    drop_in(world).write_text("[Service]\nEnvironment=REIFY_WORKTREE_BASE=/elsewhere/.worktrees\n")


def _delete_gc_line(world):
    (world["state"] / "crontab").write_text("15 3 * * * /usr/bin/true\n")


def _disable_timer(world):
    (world["state"] / "timer-enabled").unlink()


@pytest.mark.parametrize("mutate, names", [
    (_change_source_trim,
     lambda w: f"differs from what apply installs: {lib(w) / 'prune-unconsulted-target.sh'}"),
    (_rewrite_drop_in, lambda w: f"differs from what apply installs: {drop_in(w)}"),
    (_delete_gc_line, lambda w: "crontab: not in canonical form"),
    (_disable_timer, lambda w: f"{UNIT}.timer is-enabled=disabled"),
])
def test_check_reports_drift_after_apply(world, mutate, names):
    assert run(world).returncode == 0
    mutate(world)

    result = run(world, "--check", BACKUP_LABEL="other")

    assert result.returncode == 1
    assert names(world) in result.stderr


@pytest.mark.parametrize("rel", [
    "scripts/prune-unconsulted-target.sh",
    "scripts/gc-worktree-targets.sh",
    f"deploy/systemd/{UNIT}.service",
    f"deploy/systemd/{UNIT}.timer",
])
def test_missing_deliverable_refuses_before_touching_the_host(world, rel):
    (world["source"] / rel).unlink()
    result = run(world)
    assert result.returncode == 1
    assert "deliverable missing" in result.stderr
    assert_nothing_installed(world)


@pytest.mark.parametrize("mutate, message", [
    (lambda s: (s / "scripts/prune-unconsulted-target.sh").write_text(
        GOOD_TRIM + 'source "$(dirname "$0")/lib.sh"\n'), "sources another file"),
    (lambda s: (s / "scripts/prune-unconsulted-target.sh").chmod(0o644), "not executable"),
    (lambda s: (s / f"deploy/systemd/{UNIT}.service").write_text(
        "[Service]\nExecStart=/home/leo/src/reify/scripts/prune-unconsulted-target.sh\n"),
     "installed copy"),
    (lambda s: (s / "scripts/gc-worktree-targets.sh").write_text("#!/usr/bin/env bash\n"),
     "still wipe the warm target"),
    (lambda s: (s / f"deploy/systemd/{UNIT}.service").write_text(
        "[Service]\nType=oneshot\n"
        f"ExecStart=%h/{LIB_REL}/prune-unconsulted-target.sh"
        " --lock %h/src/reify/.worktrees/_merge-verify.lock"
        " %h/src/reify/.worktrees/_merge-verify/target/debug\n"),
     "REIFY_WORKTREE_BASE"),
    (lambda s: (s / "scripts/gc-worktree-targets.sh").write_text(
        "#!/usr/bin/env bash\nWORKTREE_DIR=$HOME/src/reify/.worktrees\n"
        'case "$wt" in *_merge-verify*) continue ;; esac\n'),
     "REIFY_WORKTREE_BASE"),
    (lambda s: (s / "scripts/gc-worktree-targets.sh").write_text(
        "#!/usr/bin/env bash\n#   REIFY_WORKTREE_BASE=DIR   sweep root\n"
        "WORKTREE_DIR=$HOME/src/reify/.worktrees\n"
        'case "$wt" in *_merge-verify*) continue ;; esac\n'),
     "REIFY_WORKTREE_BASE"),
])
def test_contract_violation_refuses(world, mutate, message):
    mutate(world["source"])
    result = run(world)
    assert result.returncode == 1
    assert message in result.stderr
    assert_nothing_installed(world)


def test_apply_installs_a_drop_in_naming_the_roster_worktree_base(world):
    result = run(world)
    assert result.returncode == 0, result.stderr
    lines = drop_in(world).read_text().splitlines()
    assert "[Service]" in lines
    environment = [line for line in lines if line.startswith("Environment=")]
    assert environment == [f"Environment=REIFY_WORKTREE_BASE={worktree_base(world)}"]


def test_a_differing_drop_in_is_backed_up(world):
    old = "[Service]\nEnvironment=REIFY_WORKTREE_BASE=/elsewhere/.worktrees\n"
    drop_in(world).parent.mkdir(parents=True)
    drop_in(world).write_text(old)

    result = run(world)

    assert result.returncode == 0, result.stderr
    assert (lib(world) / "worktree-base.conf.bak-testlabel").read_text() == old
    assert f"Environment=REIFY_WORKTREE_BASE={worktree_base(world)}" in drop_in(world).read_text()


@pytest.mark.parametrize("worktree_dir", ["t%rees", "t rees"])
def test_an_unsafe_worktree_base_refuses_before_ssh(world, worktree_dir):
    write_roster(world["roster"].parent, world["remote_reify"], worktree_dir)
    (world["remote_reify"] / worktree_dir / "_merge-verify/target").mkdir(parents=True)

    result = run(world)

    assert result.returncode == 1
    assert f"{world['remote_reify']}/{worktree_dir}" in result.stderr
    assert ssh_hosts(world) == []
    assert_nothing_installed(world)


@pytest.mark.parametrize("env, message", [
    ({"FAKE_MOUNT_OPTS": "rw,noatime"}, "noatime"),
    ({"FAKE_NO_BUS": "1"}, "no systemd --user bus"),
])
def test_preflight_failure_refuses(world, env, message):
    result = run(world, **env)
    assert result.returncode == 1
    assert message in result.stderr
    assert_nothing_installed(world)


def test_missing_target_dir_refuses(world):
    (world["remote_reify"] / WORKTREE_DIR / "_merge-verify/target").rmdir()
    result = run(world)
    assert result.returncode == 1
    assert "missing" in result.stderr
    assert_nothing_installed(world)


@pytest.mark.parametrize("env", [{"FAKE_START_RC": "1"}, {"FAKE_RESULT": "exit-code"}])
def test_failed_first_run_exits_non_zero(world, env):
    result = run(world, **env)
    assert result.returncode == 1
    assert "fake journal" in result.stderr


@pytest.mark.parametrize("env, drift_line", [
    ({"FAKE_ENABLE_NOOP": "1"}, f"{UNIT}.timer is-enabled"),
    ({"FAKE_CRONTAB_WRITE_NOOP": "1"}, "crontab: not in canonical form"),
])
def test_apply_fails_when_drift_remains_after_enable(world, env, drift_line):
    result = run(world, **env)

    assert result.returncode == 1
    assert drift_line in result.stderr
    assert "still differs from the install after apply" in result.stderr
    assert f"--user start {UNIT}.service" not in systemctl_calls(world)


def test_a_failing_crontab_read_aborts_before_installing(world):
    before = (world["state"] / "crontab").read_text()

    result = run(world, FAKE_CRONTAB_LIST_FAIL="1")

    assert result.returncode == 1
    assert "cannot open spool" in result.stderr
    assert "crontab -l failed" in result.stderr
    assert (world["state"] / "crontab").read_text() == before
    assert not (lib(world) / "crontab.bak-testlabel").exists()
    assert_nothing_installed(world)


def test_unexpected_argument_is_cli_misuse(world):
    result = run(world, "--force")
    assert result.returncode == 2
    assert "unexpected argument" in result.stderr
