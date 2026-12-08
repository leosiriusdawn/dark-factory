"""Tests for the leftover ``df-verify-*.scope`` startup reaper (task 2829).

Covers the project-tagged verify-scope naming and the tag-scoped startup
sweep that stops only THIS project's leftover verify scopes:

  step-3/4  — ``verify._verify_scope_name``: the tagged, uuid-suffixed
              ``df-verify-{tag}-<hex>.scope`` unit name, built through
              ``shared/src/shared/verify_scope_tag.py``, which also owns the
              per-project tag rule and its tests. ``_run_cmd`` refuses a
              scoped run whose tag that rule would not accept.
  step-5/6  — ``verify.reap_leftover_verify_scopes``: a TAG-SCOPED
              ``systemctl --user list-units`` enumeration + defensive
              re-filter + per-unit ``_kill_cgroup_scope`` reap, returning
              a report whose failed enumeration is never mistaken for an
              empty one (task 12038). Driven through the PATH shims
              ``_fake_systemctl`` and ``_fake_systemd_run``.

The tag scoping is the cross-project-safety guarantee: all
``orchestrator-*.service`` units share ONE per-user ``systemctl --user``
session, so a bare-glob ``df-verify-*.scope`` sweep would reap a sibling
project's LIVE in-flight verify scope. Embedding a per-project tag confines
each orchestrator's sweep to its own leftovers.
"""
import logging
import os
import re
import shutil
import time
from pathlib import Path

import pytest
from _fake_systemctl import fake_systemctl as fake_systemctl
from _fake_systemctl import recorded_calls
from _fake_systemd_run import fake_systemd_run as fake_systemd_run
from _verify_scope_sweep_rig import (
    CURRENT_STAMP_USEC,
    INCARNATION_START,
    PREDECESSOR_STAMP_USEC,
    show_reply,
    signals_sent_to,
)
from shared.proc_group import pid_running
from shared.verify_scope_tag import parse_verify_scope_unit, scope_tag_for

from orchestrator import verify

pytestmark = pytest.mark.medium

UNREACHED_COMMAND_TIMEOUT_SECS = 120
TIMED_OUT_CHILD_SLEEP_SECS = 30
SYSTEMCTL_TIMEOUT_UNDER_TEST_SECS = 2.0


class TestVerifyScopeName:
    """``verify._verify_scope_name`` builds a tagged, uuid-suffixed scope unit name."""

    def test_name_has_prefix_tag_and_scope_suffix(self) -> None:
        """The name preserves the ``df-verify-`` prefix (so existing prefix
        matchers still work), embeds the tag segment, and ends in ``.scope``
        with a 12-hex uuid segment between the tag and the suffix."""
        tag = 'myproj-1a2b3c4d'
        name = verify._verify_scope_name(tag)
        assert name.startswith(f'df-verify-{tag}-'), name
        assert name.endswith('.scope'), name
        m = re.fullmatch(rf'df-verify-{re.escape(tag)}-([0-9a-f]{{12}})\.scope', name)
        assert m, f'unexpected scope-name shape: {name!r}'

    def test_each_call_has_unique_uuid_segment(self) -> None:
        """Every call yields a distinct uuid segment so concurrent verifies
        never collide on a scope unit name."""
        tag = 'myproj-1a2b3c4d'
        names = {verify._verify_scope_name(tag) for _ in range(20)}
        assert len(names) == 20, f'expected 20 unique scope names; got {len(names)}'

    def test_name_parses_with_the_shared_parser(self) -> None:
        """The name is built through the shared rule, so the load recorder's
        parser reads back exactly the tag and a 12-hex instance."""
        tag = 'myproj-1a2b3c4d'
        unit = parse_verify_scope_unit(verify._verify_scope_name(tag))
        assert unit is not None
        assert unit.tag == tag
        assert re.fullmatch(r'[0-9a-f]{12}', unit.instance), unit

    def test_a_tag_the_shared_parser_would_not_read_is_refused(self) -> None:
        with pytest.raises(ValueError, match='Bad Tag'):
            verify._verify_scope_name('Bad Tag')


class TestRunCmdRefusesAScopeItCannotName:
    """The tag is checked where ``_run_cmd``'s arguments enter, before any spawn,
    whether or not this host has ``systemd-run``."""

    @pytest.fixture(autouse=True)
    def no_systemd_run(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(shutil, 'which', lambda _name: None)

    @pytest.mark.asyncio
    async def test_a_scoped_run_without_a_tag_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match='scope_tag'):
            await verify._run_cmd(
                'touch spawned', tmp_path,
                timeout=UNREACHED_COMMAND_TIMEOUT_SECS, use_cgroup_scope=True,
            )
        assert not (tmp_path / 'spawned').exists()

    @pytest.mark.asyncio
    async def test_a_scoped_run_with_a_malformed_tag_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match='Bad Tag'):
            await verify._run_cmd(
                'touch spawned', tmp_path,
                timeout=UNREACHED_COMMAND_TIMEOUT_SECS, use_cgroup_scope=True,
                scope_tag='Bad Tag',
            )
        assert not (tmp_path / 'spawned').exists()

    @pytest.mark.asyncio
    async def test_an_unscoped_run_needs_no_tag(self, tmp_path: Path) -> None:
        rc, output, timed_out = await verify._run_cmd(
            'echo hi', tmp_path, timeout=UNREACHED_COMMAND_TIMEOUT_SECS,
        )
        assert (rc, output, timed_out) == (0, 'hi\n', False)


class TestReapLeftoverVerifyScopes:
    """``verify.reap_leftover_verify_scopes`` enumerates + reaps ONLY this
    project's leftover verify scopes, and reports a failed enumeration as a
    typed outcome rather than as "nothing to reap"."""

    @pytest.mark.asyncio
    async def test_enumeration_is_tag_scoped_and_reaps_matching_units(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        tag = scope_tag_for(tmp_path)
        unit_a = f'df-verify-{tag}-aaa111aaa111.scope'
        unit_b = f'df-verify-{tag}-bbb222bbb222.scope'
        sibling = 'df-verify-siblingproj-99887766-ccc333ccc333.scope'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units)
    echo '{unit_a} loaded active running Verify A'
    echo '{unit_b} loaded active running Verify B'
    echo '{sibling} loaded active running Sibling verify'
    exit 0;;
  show) {show_reply(PREDECESSOR_STAMP_USEC)}; exit 0;;
  is-active) echo inactive; exit 3;;
esac
""")

        report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report.reaped == (unit_a, unit_b), report
        assert report.enumeration_failure is None, report
        calls = recorded_calls(fake_systemctl)
        enum_calls = [c for c in calls if c[1] == 'list-units']
        assert enum_calls == [[
            '--user', 'list-units', '--all', '--plain', '--no-legend',
            f'df-verify-{tag}-*.scope',
        ]], calls
        for unit in (unit_a, unit_b):
            assert ['--user', 'kill', '--signal=SIGKILL', unit] in calls, unit
            assert ['--user', 'stop', unit] in calls, unit
        assert not any(sibling in c for c in calls), calls

    @pytest.mark.asyncio
    async def test_sweep_is_keyed_by_the_shared_tag(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        """The enumeration glob is the shared rule's tag for the root, so the
        sweep and the load recorder key the same project the same way, even for
        a basename the slug has to sanitise."""
        root = tmp_path / 'My_Solar Challenge'
        root.mkdir()
        _script_systemctl(tmp_path, monkeypatch, 'case "$2" in list-units) exit 0;; esac\n')

        await verify.reap_leftover_verify_scopes(root, INCARNATION_START)

        enum = next(c for c in recorded_calls(fake_systemctl) if c[1] == 'list-units')
        assert enum[-1] == f'df-verify-{scope_tag_for(root)}-*.scope', enum

    @pytest.mark.asyncio
    async def test_surviving_scope_is_not_reported_and_is_warned(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        """A scope still ACTIVE after the reap attempt is not reported reaped
        and is surfaced at WARNING: a best-effort ``_kill_cgroup_scope`` can
        leave a genuinely un-killable scope alive."""
        tag = scope_tag_for(tmp_path)
        dead = f'df-verify-{tag}-dead000dead0.scope'
        alive = f'df-verify-{tag}-alive0alive0.scope'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units)
    echo '{dead} loaded active running Verify dead'
    echo '{alive} loaded active running Verify alive'
    exit 0;;
  show) {show_reply(PREDECESSOR_STAMP_USEC)}; exit 0;;
  is-active)
    if [ "$3" = '{alive}' ]; then echo active; exit 0; fi
    echo inactive; exit 3;;
esac
""")

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report.reaped == (dead,), report
        assert report.survivors == (alive,), report
        warnings = _warnings(caplog)
        assert any(alive in m for m in warnings), warnings
        assert all(dead not in m for m in warnings), warnings

    @pytest.mark.asyncio
    async def test_enumeration_failure_is_reported_not_treated_as_no_leftovers(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        tag = scope_tag_for(tmp_path)
        _script_systemctl(tmp_path, monkeypatch, """
case "$2" in
  list-units)
    echo 'Failed to connect to bus: Resource temporarily unavailable' >&2
    exit 1;;
esac
""")

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report.reaped == (), report
        failure = report.enumeration_failure
        assert failure is not None, report
        assert failure.returncode == 1, failure
        assert 'Failed to connect to bus' in failure.stderr, failure
        assert [c[1] for c in recorded_calls(fake_systemctl)] == ['list-units']
        assert any(
            tag in m and 'Failed to connect to bus' in m for m in _warnings(caplog)
        ), _warnings(caplog)

    @pytest.mark.asyncio
    async def test_spawn_failure_is_reported_not_raised(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture, fake_systemd_run: Path,
    ) -> None:
        badctl = tmp_path / 'badctl'
        badctl.mkdir()
        systemctl = badctl / 'systemctl'
        systemctl.write_text('#!/nonexistent/interpreter\n')
        systemctl.chmod(0o755)
        fake_systemd_run_bin = os.environ['PATH'].split(os.pathsep)[0]
        # PATH holds nothing else: on ENOENT the spawn's PATH search moves on
        # to the next entry, which would reach the host's real systemctl.
        monkeypatch.setenv('PATH', f'{badctl}{os.pathsep}{fake_systemd_run_bin}')

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        failure = report.enumeration_failure
        assert failure is not None, report
        assert failure.returncode is None, failure
        assert failure.error is not None and 'FileNotFoundError' in failure.error, failure
        assert _warnings(caplog), 'a failed spawn must be warned about'

    @pytest.mark.asyncio
    async def test_clean_empty_listing_is_no_failure(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        _script_systemctl(tmp_path, monkeypatch, 'case "$2" in list-units) exit 0;; esac\n')

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report == verify.VerifyScopeReapReport()
        assert _warnings(caplog) == []

    @pytest.mark.asyncio
    async def test_returns_empty_when_systemctl_absent(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        empty = tmp_path / 'empty'
        empty.mkdir()
        monkeypatch.setenv('PATH', str(empty))

        report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report == verify.VerifyScopeReapReport()

    @pytest.mark.asyncio
    async def test_run_systemctl_user_timeout_is_an_outcome_and_kills_the_child(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        fake_systemctl: Path,
    ) -> None:
        pid_file = tmp_path / 'fake.pid'
        _script_systemctl(tmp_path, monkeypatch, f"echo $$ > '{pid_file}'\n")
        monkeypatch.setenv('FAKE_SYSTEMCTL_SLEEP_SECS', str(TIMED_OUT_CHILD_SLEEP_SECS))

        outcome = await verify.run_systemctl_user(
            'list-units', timeout_secs=SYSTEMCTL_TIMEOUT_UNDER_TEST_SECS,
        )

        assert outcome.returncode is None, outcome
        assert outcome.error is not None and 'timed out' in outcome.error, outcome
        assert not outcome.ok
        assert not pid_running(int(pid_file.read_text())), 'the timed-out child must be killed'

    @pytest.mark.parametrize(
        ('token', 'rc', 'stderr', 'bucket'),
        [
            ('inactive', 3, '', 'reaped'),
            ('inactive', 4, 'Unit df-verify-x.scope could not be found.', 'reaped'),
            ('failed', 3, '', 'reaped'),
            ('active', 0, '', 'survivors'),
            ('deactivating', 3, '', 'survivors'),
            ('', 1, 'Failed to connect to bus', 'unconfirmed'),
            ('banana', 0, '', 'unconfirmed'),
        ],
    )
    @pytest.mark.asyncio
    async def test_is_active_token_decides_the_bucket(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        fake_systemctl: Path, fake_systemd_run: Path,
        token: str, rc: int, stderr: str, bucket: str,
    ) -> None:
        unit = f'df-verify-{scope_tag_for(tmp_path)}-abc123abc123.scope'
        print_token = f"echo '{token}'" if token else ':'
        print_stderr = f"echo '{stderr}' >&2" if stderr else ':'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units) echo '{unit} loaded active running Verify'; exit 0;;
  show) {show_reply(PREDECESSOR_STAMP_USEC)}; exit 0;;
  is-active) {print_token}; {print_stderr}; exit {rc};;
esac
""")

        report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        buckets = {
            'reaped': report.reaped,
            'survivors': report.survivors,
            'unconfirmed': report.unconfirmed,
        }
        assert buckets == {
            name: (unit,) if name == bucket else () for name in buckets
        }, report

    @pytest.mark.asyncio
    async def test_unconfirmed_scope_is_warned_with_the_probe_failure(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        unit = f'df-verify-{scope_tag_for(tmp_path)}-abc123abc123.scope'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units) echo '{unit} loaded active running Verify'; exit 0;;
  show) {show_reply(PREDECESSOR_STAMP_USEC)}; exit 0;;
  is-active) echo 'Failed to connect to bus' >&2; exit 1;;
esac
""")

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert unit not in report.reaped, report
        assert any(
            unit in m and 'Failed to connect to bus' in m for m in _warnings(caplog)
        ), _warnings(caplog)


    @pytest.mark.asyncio
    async def test_scope_started_after_the_incarnation_began_is_spared(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        """A same-tag scope that became active after this incarnation began is
        this incarnation's own live verify, launched by a startup service
        before the sweep ran (task 3501): it is spared, never killed."""
        tag = scope_tag_for(tmp_path)
        old = f'df-verify-{tag}-01d01d01d01d.scope'
        new = f'df-verify-{tag}-0e00e00e00e0.scope'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units)
    echo '{old} loaded active running Verify old'
    echo '{new} loaded active running Verify new'
    exit 0;;
  show)
    if [ "$3" = '{old}' ]; then {show_reply(PREDECESSOR_STAMP_USEC)}; exit 0; fi
    {show_reply(CURRENT_STAMP_USEC)}; exit 0;;
  is-active) echo inactive; exit 3;;
esac
""")

        report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report.reaped == (old,), report
        assert report.spared == (new,), report
        assert signals_sent_to(new, recorded_calls(fake_systemctl)) == []

    @pytest.mark.parametrize(
        ('stamp', 'load_state', 'rc', 'stderr', 'bucket'),
        [
            (PREDECESSOR_STAMP_USEC, 'loaded', 0, '', 'reaped'),
            (INCARNATION_START.monotonic_usec - 1, 'loaded', 0, '', 'reaped'),
            (INCARNATION_START.monotonic_usec, 'loaded', 0, '', 'spared'),
            (CURRENT_STAMP_USEC, 'loaded', 0, '', 'spared'),
            (0, 'loaded', 0, '', 'undated'),
            (None, 'loaded', 1, 'Failed to connect to bus', 'undated'),
            ('banana', 'loaded', 0, '', 'undated'),
            (0, 'not-found', 0, '', 'vanished'),
        ],
    )
    @pytest.mark.asyncio
    async def test_activation_stamp_decides_the_origin_bucket(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        fake_systemctl: Path, fake_systemd_run: Path,
        stamp: object, load_state: str, rc: int, stderr: str, bucket: str,
    ) -> None:
        unit = f'df-verify-{scope_tag_for(tmp_path)}-abc123abc123.scope'
        print_stamp = ':' if stamp is None else show_reply(stamp, load_state)
        print_stderr = f"echo '{stderr}' >&2" if stderr else ':'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units) echo '{unit} loaded active running Verify'; exit 0;;
  show) {print_stamp}; {print_stderr}; exit {rc};;
  is-active) echo inactive; exit 3;;
esac
""")

        report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        buckets = {
            'reaped': report.reaped,
            'survivors': report.survivors,
            'unconfirmed': report.unconfirmed,
            'spared': report.spared,
            'undated': report.undated,
            'vanished': report.vanished,
        }
        assert buckets == {
            name: (unit,) if name == bucket else () for name in buckets
        }, report
        if bucket in ('spared', 'undated', 'vanished'):
            assert signals_sent_to(unit, recorded_calls(fake_systemctl)) == []

    @pytest.mark.asyncio
    async def test_undated_scope_is_warned_with_the_probe_failure(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        unit = f'df-verify-{scope_tag_for(tmp_path)}-abc123abc123.scope'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units) echo '{unit} loaded active running Verify'; exit 0;;
  show) echo 'Failed to connect to bus' >&2; exit 1;;
  is-active) echo inactive; exit 3;;
esac
""")

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report.undated == (unit,), report
        assert any(
            unit in m and 'Failed to connect to bus' in m for m in _warnings(caplog)
        ), _warnings(caplog)

    @pytest.mark.asyncio
    async def test_undated_warning_names_the_unreadable_stamp(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        """A probe that succeeded but printed an unreadable stamp has no
        stderr to show, so the warning names what it printed."""
        unit = f'df-verify-{scope_tag_for(tmp_path)}-abc123abc123.scope'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units) echo '{unit} loaded active running Verify'; exit 0;;
  show) {show_reply('banana')}; exit 0;;
  is-active) echo inactive; exit 3;;
esac
""")

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report.undated == (unit,), report
        assert any(unit in m and 'banana' in m for m in _warnings(caplog)), _warnings(caplog)

    @pytest.mark.asyncio
    async def test_scope_gone_before_its_probe_is_neither_killed_nor_warned(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        """A live verify of this incarnation can finish and be collected
        between the listing and its probe; systemd then no longer knows it."""
        unit = f'df-verify-{scope_tag_for(tmp_path)}-abc123abc123.scope'
        _script_systemctl(tmp_path, monkeypatch, f"""
case "$2" in
  list-units) echo '{unit} loaded active running Verify'; exit 0;;
  show) {show_reply(0, 'not-found')}; exit 0;;
esac
""")

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            report = await verify.reap_leftover_verify_scopes(tmp_path, INCARNATION_START)

        assert report.vanished == (unit,), report
        assert report.undated == (), report
        assert signals_sent_to(unit, recorded_calls(fake_systemctl)) == []
        assert _warnings(caplog) == []


class TestIncarnationStart:
    def test_incarnation_start_now_is_monotonic_microseconds(self) -> None:
        """The cutoff is on CLOCK_MONOTONIC in microseconds, the clock and unit
        systemd stamps ActiveEnterTimestampMonotonic on."""
        before = time.monotonic_ns() // 1000
        start = verify.IncarnationStart.now()
        after = time.monotonic_ns() // 1000
        assert before <= start.monotonic_usec <= after

def _script_systemctl(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, body: str) -> None:
    """Make the fake ``systemctl`` source *body* on each call (``$2`` is the
    subcommand, ``$3`` its first argument)."""
    script = tmp_path / 'systemctl-script.sh'
    script.write_text(body)
    monkeypatch.setenv('FAKE_SYSTEMCTL_SCRIPT', str(script))


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.levelno >= logging.WARNING and r.name == 'orchestrator.verify'
    ]
