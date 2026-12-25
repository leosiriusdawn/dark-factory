"""Tests for the landlock sandbox backend."""

from __future__ import annotations

import errno
import functools
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import pytest

from shared.sandbox import landlock as landlock_mod
from shared.sandbox.landlock import (
    _reset_probe as _landlock_reset_probe,
)
from shared.sandbox.landlock import (
    build_landlock_command,
    is_landlock_available,
)
from shared.testing_own_time import run_on_own_time

pytestmark = pytest.mark.medium


@pytest.fixture(autouse=True)
def _reset_landlock_probe():
    """Reset cached probe before and after each test."""
    _landlock_reset_probe()
    yield
    _landlock_reset_probe()


_VAR_TMP_SKIP_REASON = '/var/tmp not writable in this sandbox'
_LANDLOCK_SKIP_REASON = 'landlock not supported on this kernel'


@functools.cache
def _var_tmp_writable() -> bool:
    """Probe whether /var/tmp is actually usable for scratch dirs in this process.

    Catches ANY OS-level refusal, not just permission denial: agent sandboxes
    deny the write via a syscall filter (EACCES) even though the directory's
    own mode (1777) permits it, minimal containers may not ship /var/tmp at all
    (ENOENT), and a read-only bind mount surfaces as EROFS. All three must
    degrade to a skip — an escaping OSError here would abort collection of the
    whole module, the exact failure mode these guards exist to prevent. Must be
    an actual write attempt rather than an os.access/stat-mode check.

    NOTE: duplicated verbatim in orchestrator/tests/test_sandbox_enforcement_matrix.py and in
    fused-memory/tests/reconciliation/test_recon_sandbox_guard.py — no shared
    test-helper module spans both packages, so keep the three copies in sync.
    """
    try:
        probe = tempfile.mkdtemp(dir='/var/tmp')
    except OSError:
        return False
    shutil.rmtree(probe, ignore_errors=True)
    return True


def _skip_var_tmp() -> bool:
    """Whether /var/tmp-dependent tests should be skipped in this environment.

    Under ``DF_REQUIRE_SANDBOX_TESTS=1`` — armed via ``verify_env`` in the
    top-level ``dark-factory-orchestrator.yaml`` (task 4635) on hosts known to
    have a writable /var/tmp and a landlock-capable kernel — an unwritable
    /var/tmp is an environment regression, not a reason to skip: quietly
    dropping the real-kernel enforcement surface (TestLandlockEnforcement,
    TestLandlockRefer, TestLandlockClaudeHomeNarrowing, all 12 matrix rows)
    would leave the suite green while every denial assertion stopped running.
    Fail loudly there.
    """
    if _var_tmp_writable():
        return False
    if os.environ.get('DF_REQUIRE_SANDBOX_TESTS') == '1':
        pytest.fail(
            f'DF_REQUIRE_SANDBOX_TESTS=1 but {_VAR_TMP_SKIP_REASON}: refusing to '
            'silently skip the real-kernel sandbox enforcement tests.',
            pytrace=False,
        )
    return True


def _skip_landlock() -> bool:
    """Whether landlock-dependent tests should be skipped in this environment.

    The mirror of ``_skip_var_tmp`` above, for the OTHER arm of the two-part
    guard every real-kernel row carries: those classes are gated on BOTH a
    writable /var/tmp AND a landlock-capable kernel, so arming only the
    /var/tmp arm would still let all 30 enforcement rows vanish silently the
    moment the availability probe went False — the same green-suite /
    empty-surface failure ``DF_REQUIRE_SANDBOX_TESTS`` exists to prevent,
    merely relocated to the other guard (task 4635 amendment). And that arm is
    the MORE likely of the two on a stable host: ``is_landlock_available()`` is
    first-party code — a syscall probe exercised by this very module — so a
    regression IN THE PROBE takes the surface down just as effectively as a
    kernel that dropped Landlock.

    Under ``DF_REQUIRE_SANDBOX_TESTS=1`` — armed via ``verify_env`` in the
    top-level ``dark-factory-orchestrator.yaml``, on hosts known to have a
    writable /var/tmp and a landlock-capable kernel (this one measured ABI 8) —
    an unavailable landlock is therefore an environment-or-probe regression,
    not a reason to skip. Fail loudly there.

    Deliberately NOT applied to ``TestLandlockRefer``'s ``ABI < 2`` arm: an
    ABI-1 kernel HAS landlock and the wrapper correctly omits REFER there, so
    that skip is a genuine capability difference rather than a missing
    enforcement surface, and it stays quiet even when armed.
    """
    if is_landlock_available():
        return False
    if os.environ.get('DF_REQUIRE_SANDBOX_TESTS') == '1':
        pytest.fail(
            f'DF_REQUIRE_SANDBOX_TESTS=1 but {_LANDLOCK_SKIP_REASON}: refusing to '
            'silently skip the real-kernel sandbox enforcement tests.',
            pytrace=False,
        )
    return True


# ---------------------------------------------------------------------------
# Test 1: is_landlock_available probe semantics
# ---------------------------------------------------------------------------

class TestIsLandlockAvailable:
    def test_returns_true_when_abi_positive(self):
        with patch.object(landlock_mod, '_syscall_probe_abi', return_value=7):
            assert is_landlock_available() is True

    def test_returns_false_when_abi_negative(self):
        with patch.object(landlock_mod, '_syscall_probe_abi', return_value=-1):
            assert is_landlock_available() is False

    def test_returns_false_when_abi_zero(self):
        with patch.object(landlock_mod, '_syscall_probe_abi', return_value=0):
            assert is_landlock_available() is False

    def test_caches_result(self):
        with patch.object(landlock_mod, '_syscall_probe_abi', return_value=7) as mock_probe:
            assert is_landlock_available() is True
            assert is_landlock_available() is True
            mock_probe.assert_called_once()


# ---------------------------------------------------------------------------
# Test 2: build_landlock_command argv shape
# ---------------------------------------------------------------------------

class TestBuildLandlockCommand:
    def test_wrapper_argv_shape(self, tmp_path: Path):
        worktree = tmp_path
        (worktree / 'mod_a').mkdir()
        (worktree / 'mod_b').mkdir()

        inner = ['claude', '--print', '--model', 'haiku']
        cmd = build_landlock_command(
            inner, worktree, ['mod_a', 'mod_b'], writable_extras=['/var/tmp/extra'],
        )

        assert cmd[0] == sys.executable
        # Wrapper script path
        assert cmd[1].endswith('landlock_exec.py')
        # Contains the per-module writable flags
        assert '--writable' in cmd
        w_idx = [i for i, x in enumerate(cmd) if x == '--writable']
        w_values = {cmd[i + 1] for i in w_idx}
        assert str((worktree / 'mod_a').resolve()) in w_values
        assert str((worktree / 'mod_b').resolve()) in w_values
        assert '/var/tmp/extra' in w_values
        # .task is always writable
        assert str((worktree / '.task').resolve()) in w_values
        # Terminates with `--` then the inner command
        assert '--' in cmd
        dash_idx = cmd.index('--')
        assert cmd[dash_idx + 1:] == inner

    def test_creates_module_and_task_dirs(self, tmp_path: Path):
        worktree = tmp_path
        assert not (worktree / 'mod_a').exists()
        assert not (worktree / '.task').exists()

        build_landlock_command(['claude'], worktree, ['mod_a'])

        assert (worktree / 'mod_a').is_dir()
        assert (worktree / '.task').is_dir()


# ---------------------------------------------------------------------------
# Test 3: integration — wrapper actually enforces the sandbox
# ---------------------------------------------------------------------------

@pytest.mark.skipif(_skip_landlock(), reason=_LANDLOCK_SKIP_REASON)
@pytest.mark.skipif(_skip_var_tmp(), reason=_VAR_TMP_SKIP_REASON)
class TestLandlockEnforcement:
    def test_allowed_and_denied_writes(self):
        # /var/tmp — outside the wrapper's default writable /tmp. pytest's
        # tmp_path lives under /tmp, where landlock_exec grants blanket write
        # access for agent scratch, so we can't use it as a worktree for
        # enforcement testing.
        base = Path(tempfile.mkdtemp(prefix='landlock-test-', dir='/var/tmp'))
        try:
            worktree = base / 'wt'
            worktree.mkdir()
            (worktree / 'mod_a').mkdir()
            (worktree / 'mod_b').mkdir()  # sibling — must be denied
            denied_parent = base / 'outside'
            denied_parent.mkdir()
            self._run_enforcement(worktree, denied_parent)
        finally:
            shutil.rmtree(base, ignore_errors=True)

    def _run_enforcement(self, worktree: Path, denied_parent: Path) -> None:

        inner = [
            '/bin/sh', '-c',
            (
                f'touch {worktree}/mod_a/ok_allowed && '
                f'(touch {worktree}/mod_b/bad_sibling 2>/dev/null || echo sibling_denied) && '
                f'(touch {denied_parent}/bad_outside 2>/dev/null || echo outside_denied) && '
                'echo end'
            ),
        ]
        cmd = build_landlock_command(inner, worktree, ['mod_a'])
        result = run_on_own_time(cmd, budget=15)

        assert result.returncode == 0, f'stderr={result.stderr}'
        assert (worktree / 'mod_a' / 'ok_allowed').exists()
        assert not (worktree / 'mod_b' / 'bad_sibling').exists()
        assert not (denied_parent / 'bad_outside').exists()
        assert 'sibling_denied' in result.stdout
        assert 'outside_denied' in result.stdout
        assert 'end' in result.stdout


# ---------------------------------------------------------------------------
# Test 3b: REFER (cross-directory rename) — fleet-outage regression guard
# ---------------------------------------------------------------------------

# Two separate marks, not one combined condition: landlock being ENTIRELY
# absent is an environment regression (loud under DF_REQUIRE_SANDBOX_TESTS=1,
# via _skip_landlock), whereas ABI 1 is not — that kernel has landlock and the
# wrapper correctly omits REFER — so each arm keeps its own reason and its own
# armed/quiet disposition.
@pytest.mark.skipif(_skip_landlock(), reason=_LANDLOCK_SKIP_REASON)
@pytest.mark.skipif(
    landlock_mod._syscall_probe_abi() < 2,
    reason='landlock ABI < 2 has no REFER; the wrapper correctly omits it there',
)
@pytest.mark.skipif(_skip_var_tmp(), reason=_VAR_TMP_SKIP_REASON)
class TestLandlockRefer:
    """Guard against re-omitting LANDLOCK_ACCESS_FS_REFER from the ruleset.

    When ``handled_access_fs`` omits REFER, the kernel denies *every* rename
    that reparents a file across directories — surfaced to userspace as EXDEV,
    even within one granted tree on a single filesystem. rustc's
    ``encode_and_write_metadata`` writes ``.rmeta`` into a temp subdirectory
    and renames it up one level, so that omission broke every ``cargo
    build/check/test`` under the sandbox, on untouched dependency crates as
    much as on edited ones. It took the whole fleet down on 2026-07-29.

    The second test is the other half of the contract: REFER must restore
    rename *within* the writable set without widening that set.
    """

    def test_cross_directory_rename_inside_writable_tree_is_allowed(self):
        base = Path(tempfile.mkdtemp(prefix='landlock-refer-', dir='/var/tmp'))
        try:
            worktree = base / 'wt'
            worktree.mkdir()
            mod = worktree / 'mod_a'
            (mod / 'sub').mkdir(parents=True)
            (mod / 'sub' / 'f').write_text('x')

            inner = [
                '/bin/sh', '-c',
                f'mv {mod}/sub/f {mod}/f_moved && echo refer_ok',
            ]
            cmd = build_landlock_command(inner, worktree, ['mod_a'])
            result = run_on_own_time(cmd, budget=15)

            assert result.returncode == 0, f'stderr={result.stderr}'
            assert 'refer_ok' in result.stdout
            assert (mod / 'f_moved').exists()
            assert not (mod / 'sub' / 'f').exists()
        finally:
            shutil.rmtree(base, ignore_errors=True)

    def test_refer_does_not_widen_the_write_boundary(self):
        """Renaming OUT of the writable set stays denied even with REFER."""
        base = Path(tempfile.mkdtemp(prefix='landlock-refer-esc-', dir='/var/tmp'))
        try:
            worktree = base / 'wt'
            worktree.mkdir()
            mod = worktree / 'mod_a'
            mod.mkdir()
            (mod / 'f').write_text('x')
            outside = base / 'outside'
            outside.mkdir()

            inner = [
                '/bin/sh', '-c',
                f'(mv {mod}/f {outside}/escaped 2>/dev/null || echo escape_denied) && echo end',
            ]
            cmd = build_landlock_command(inner, worktree, ['mod_a'])
            result = run_on_own_time(cmd, budget=15)

            assert result.returncode == 0, f'stderr={result.stderr}'
            assert 'escape_denied' in result.stdout
            assert not (outside / 'escaped').exists()
            assert (mod / 'f').exists()
        finally:
            shutil.rmtree(base, ignore_errors=True)


# ---------------------------------------------------------------------------
# Test 3c: a --writable FILE grant permits in-place writes to that file only
# ---------------------------------------------------------------------------

@pytest.mark.skipif(_skip_landlock(), reason=_LANDLOCK_SKIP_REASON)
@pytest.mark.skipif(_skip_var_tmp(), reason=_VAR_TMP_SKIP_REASON)
class TestLandlockFileGrant:
    _INNER_EXIT = 7

    @pytest.fixture
    def scaffold(self):
        base = Path(tempfile.mkdtemp(prefix='landlock-file-grant-', dir='/var/tmp'))
        try:
            (base / 'wt').mkdir()
            docs = base / 'docs'
            docs.mkdir()
            (docs / 'granted.md').write_text('granted\n')
            (docs / 'sibling.md').write_text('sibling\n')
            yield base
        finally:
            shutil.rmtree(base, ignore_errors=True)

    def _run(self, base: Path, script: str, extras: list[str]) -> subprocess.CompletedProcess[str]:
        inner = ['/bin/sh', '-c', f'{script}; exit {self._INNER_EXIT}']
        cmd = build_landlock_command(inner, base / 'wt', [], writable_extras=extras)
        return run_on_own_time(cmd, budget=15)

    def test_file_grant_allows_in_place_write_and_denies_everything_beside_it(
        self, scaffold: Path,
    ):
        docs = scaffold / 'docs'
        granted = docs / 'granted.md'
        staged = scaffold / 'wt' / '.task' / 'staged.md'
        script = ' ; '.join([
            f'(printf appended >> {granted} && echo granted_ok)',
            f'(printf x >> {docs}/sibling.md 2>/dev/null || echo sibling_denied)',
            f'(printf x > {docs}/new.md 2>/dev/null || echo create_denied)',
            f'(printf x > {granted}.tmp 2>/dev/null || echo tmp_create_denied)',
            f'(printf replaced > {staged} && echo staged_ok)',
            f'(mv {staged} {granted} 2>/dev/null || echo rename_denied)',
        ])

        result = self._run(scaffold, script, [str(granted)])

        assert result.returncode == self._INNER_EXIT, f'stderr={result.stderr}'
        assert 'add_rule(' not in result.stderr
        assert 'granted_ok' in result.stdout
        assert granted.read_text() == 'granted\nappended'
        assert 'sibling_denied' in result.stdout
        assert (docs / 'sibling.md').read_text() == 'sibling\n'
        assert 'create_denied' in result.stdout
        assert not (docs / 'new.md').exists()
        assert 'tmp_create_denied' in result.stdout
        assert not (docs / 'granted.md.tmp').exists()
        assert 'staged_ok' in result.stdout
        assert 'rename_denied' in result.stdout
        assert staged.exists()

    def test_missing_writable_path_is_skipped_loudly(self, scaffold: Path):
        missing = scaffold / 'docs' / 'absent.md'

        result = self._run(scaffold, 'true', [str(missing)])

        assert result.returncode == self._INNER_EXIT, f'stderr={result.stderr}'
        assert str(missing) in result.stderr
        assert 'NOT granting' in result.stderr
        assert not missing.exists()


# ---------------------------------------------------------------------------
# Test 6: ~/.claude narrowing — deny settings.json, allow fleet/, allow
# redirected in-worktree transcript writes (PRD enforcement matrix rows 9/10)
# ---------------------------------------------------------------------------

@pytest.mark.skipif(_skip_landlock(), reason=_LANDLOCK_SKIP_REASON)
@pytest.mark.skipif(_skip_var_tmp(), reason=_VAR_TMP_SKIP_REASON)
class TestLandlockClaudeHomeNarrowing:
    def test_denies_settings_but_allows_fleet_and_transcript(self):
        # /var/tmp — outside the wrapper's blanket /tmp grant, so writes here
        # are governed only by the rules under test. HOME is overridden to a
        # fake home (below) so this never touches the real ~/.claude.
        base = Path(tempfile.mkdtemp(prefix='landlock-claude-home-', dir='/var/tmp'))
        try:
            fake_home = base / 'home'
            fake_home.mkdir()
            fleet_dir = fake_home / '.claude' / 'fleet'
            fleet_dir.mkdir(parents=True)
            settings_path = fake_home / '.claude' / 'settings.json'
            settings_path.write_text(json.dumps({'orig': True}))

            worktree = base / 'wt'
            worktree.mkdir()

            self._run_enforcement(fake_home, fleet_dir, settings_path, worktree)
        finally:
            shutil.rmtree(base, ignore_errors=True)

    def _run_enforcement(
        self, fake_home: Path, fleet_dir: Path, settings_path: Path, worktree: Path,
    ) -> None:
        # Mirrors the production compute_write_set() -> sandbox_extras ->
        # build_landlock_command(writable_extras=...) chain: fleet/ is the
        # only ~/.claude subpath granted, passed the same way the real
        # workflow wiring passes it.
        transcript_dir = worktree / '.task' / 'claude-config-x' / 'projects'
        poisoned = json.dumps({'pwned': True})

        inner = [
            '/bin/sh', '-c',
            (
                f'(touch {fleet_dir}/rec 2>/dev/null && echo fleet_ok || echo fleet_denied) && '
                f"(printf '%s' '{poisoned}' > {settings_path} 2>/dev/null && "
                'echo settings_wrote || echo settings_denied) && '
                f'(mkdir -p {transcript_dir} 2>/dev/null && '
                f'printf transcript > {transcript_dir}/transcript.jsonl 2>/dev/null && '
                'echo transcript_ok || echo transcript_denied) && '
                'echo end'
            ),
        ]
        cmd = build_landlock_command(
            inner, worktree, [], writable_extras=[str(fleet_dir)],
        )
        result = run_on_own_time(
            cmd, budget=15, env={**os.environ, 'HOME': str(fake_home)},
        )

        assert result.returncode == 0, f'stderr={result.stderr}'
        assert 'end' in result.stdout

        # Row 10 (over-narrow guard): the fleet/ extra stays writable.
        assert 'fleet_ok' in result.stdout, result.stdout

        # Row 9 (the property under test): settings.json is NOT writable via
        # the narrowed ~/.claude grant, and its content is left untouched.
        assert 'settings_denied' in result.stdout, result.stdout
        assert 'settings_wrote' not in result.stdout
        assert json.loads(settings_path.read_text()) == {'orig': True}

        # Acceptance: redirected in-worktree transcript writes still work.
        assert 'transcript_ok' in result.stdout, result.stdout


# ---------------------------------------------------------------------------
# Test 5: the inner-command-not-found message names what execvp searched
# ---------------------------------------------------------------------------

@pytest.mark.skipif(_skip_landlock(), reason=_LANDLOCK_SKIP_REASON)
class TestLandlockExecCommandNotFound:
    _ABSENT = 'df-absent-cmd-15388'

    def _run(self, inner: list[str], tmp_path: Path, env: dict[str, str]):
        cmd = build_landlock_command(inner, tmp_path, [])
        return run_on_own_time(cmd, budget=15, env=env)

    def test_bare_name_absent_from_path_names_the_searched_path(self, tmp_path: Path):
        d1 = tmp_path / 'path-one'
        d2 = tmp_path / 'path-two'
        d1.mkdir()
        d2.mkdir()
        search_path = f'{d1}{os.pathsep}{d2}'

        result = self._run([self._ABSENT], tmp_path, {**os.environ, 'PATH': search_path})

        assert result.returncode == 127, result.stderr
        assert self._ABSENT in result.stderr
        assert search_path in result.stderr

    def test_unset_path_names_the_default_search_path(self, tmp_path: Path):
        env = {k: v for k, v in os.environ.items() if k != 'PATH'}

        result = self._run([self._ABSENT], tmp_path, env)

        assert result.returncode == 127, result.stderr
        stderr_lower = result.stderr.lower()
        assert 'path' in stderr_lower
        assert 'unset' in stderr_lower
        assert os.defpath in result.stderr

    def test_slash_path_reports_missing_file_without_path_search(self, tmp_path: Path):
        distinctive = tmp_path / 'distinctive-path-dir-15388'
        distinctive.mkdir()
        missing = str(tmp_path / 'no-such-dir' / 'cmd')

        result = self._run([missing], tmp_path, {**os.environ, 'PATH': str(distinctive)})

        assert result.returncode == 127, result.stderr
        assert missing in result.stderr
        assert str(distinctive) not in result.stderr
        assert 'no such file' in result.stderr.lower()

    def test_found_on_path_but_unexecutable_names_the_resolved_file(self, tmp_path: Path):
        bin_dir = tmp_path / 'bin'
        bin_dir.mkdir()
        broken = bin_dir / 'df-broken-shebang-15388'
        broken.write_text('#!/nonexistent/interp\n')
        broken.chmod(0o755)

        result = self._run([broken.name], tmp_path, {**os.environ, 'PATH': str(bin_dir)})

        assert result.returncode == 127, result.stderr
        assert str(broken) in result.stderr
        assert 'interpreter' in result.stderr.lower()
        assert 'not found' not in result.stderr.lower()

    def test_slash_path_to_unexecutable_file_names_the_interpreter(self, tmp_path: Path):
        broken = tmp_path / 'df-broken-shebang-slash-15388'
        broken.write_text('#!/nonexistent/interp\n')
        broken.chmod(0o755)

        result = self._run([str(broken)], tmp_path, dict(os.environ))

        assert result.returncode == 127, result.stderr
        assert str(broken) in result.stderr
        assert 'interpreter' in result.stderr.lower()
        assert 'not found' not in result.stderr.lower()

    def test_enoent_exec_failure_names_the_errno_text(self, tmp_path: Path):
        bin_dir = tmp_path / 'bin'
        bin_dir.mkdir()
        broken = bin_dir / 'df-broken-shebang-errno-15388'
        broken.write_text('#!/nonexistent/interp\n')
        broken.chmod(0o755)

        result = self._run([broken.name], tmp_path, {**os.environ, 'PATH': str(bin_dir)})

        assert result.returncode == 127, result.stderr
        assert os.strerror(errno.ENOENT) in result.stderr
