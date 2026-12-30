"""``scripts/check_review_all_program_fixture.py``, the review-all program fixture walk, run as a lead runs it.

The walk is itself run ``-I -S`` from a cwd outside the repo, which also proves
the walk is stdlib-only.
"""
from __future__ import annotations

import contextlib
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import verify_command_invariants as vci
from fleet_chain_suites import fleet_pytest_suite_names, shell_clauses
from module_budget_family import published_pairs
from review_all_program_fixture import PROGRAM_DIR, REPO_ROOT
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT, min_leg_budget_for_ceiling
from shared.testing_own_time import ProcessTreeOwnTimeClock
from shared.testing_timeout_markers import verify_cli_timeout

from df_pytest_isolation import run_in_new_session_while_progressing

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig, OrchestratorConfig

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timing(reason='must-not-hang containment of the walk process group'),
    pytest.mark.medium,
]

WALK = REPO_ROOT / 'scripts' / 'check_review_all_program_fixture.py'
EXPECTED = ('B1', 'B2', 'B3', 'B4', 'B5', 'B6', 'B7', 'B8', 'B9', 'B10', 'B11', 'B12', 'B13', 'B14', 'B16',
            'B17')
MIRRORED_PROGRAM_DIR = PROGRAM_DIR.relative_to(REPO_ROOT)
IMPORT_ANCHOR = 'from __future__ import annotations\n'
SCENARIO_LINE = re.compile(r'^(B\d+) (ok|FAIL) ')
SUMMARY_PREFIX = 'fixture walk: '
WALK_OWN_TIME_BUDGET_SECS = 240
# pytest-timeout's wall cap on the walk tests is only a backstop; the own-time budget decides their verdict.
WALK_WALL_BACKSTOP_IN_OWN_TIME_BUDGETS = 9
WALK_WALL_BACKSTOP_SECS = WALK_WALL_BACKSTOP_IN_OWN_TIME_BUDGETS * WALK_OWN_TIME_BUDGET_SECS
THIS_TREE = Path(__file__).parent.relative_to(REPO_ROOT).as_posix()


def _walk_cwd_env(tmp_path: Path, scratch: Path | None = None) -> tuple[Path, dict[str, str]]:
    """A cwd under *tmp_path*, and an env whose TMPDIR is *scratch* (default ``tmp_path/tmp``)."""
    cwd = tmp_path / 'cwd'
    scratch = scratch or tmp_path / 'tmp'
    cwd.mkdir(exist_ok=True)
    scratch.mkdir(exist_ok=True)
    return cwd, {'PATH': os.environ['PATH'], 'HOME': str(cwd), 'TMPDIR': str(scratch)}


def _walk(
    walk: Path, tmp_path: Path, scratch: Path | None = None, *,
    rows: Sequence[str] = (),
    own_time_budget: float = WALK_OWN_TIME_BUDGET_SECS,
    stall_clock: Callable[[int], Callable[[], float]] = ProcessTreeOwnTimeClock,
) -> subprocess.CompletedProcess[str]:
    """Run *walk* in its own process group, stopped once the own time *stall_clock* reads for it
    passes *own_time_budget* seconds; time its processes spend queued for a CPU is not counted.
    *rows* limits the walk to those scenario ids; empty walks them all."""
    cwd, env = _walk_cwd_env(tmp_path, scratch)
    try:
        return run_in_new_session_while_progressing(
            [sys.executable, '-I', '-S', str(walk), *(('--only', *rows) if rows else ())], progress=lambda: None,
            stall_timeout=own_time_budget, stall_clock=stall_clock, env=env, cwd=cwd,
        )
    except subprocess.TimeoutExpired as exc:
        exc.add_note(f'the walk outlasted its own-time budget of {own_time_budget}s')
        exc.add_note(f'stdout={_decode(exc.stdout)!r}')
        exc.add_note(f'stderr={_decode(exc.stderr)!r}')
        raise


def _decode(output: str | bytes | None) -> str:
    if isinstance(output, bytes):
        return output.decode(errors='replace')
    return output or ''


def _verdicts(stdout: str) -> dict[str, list[str]]:
    verdicts: dict[str, list[str]] = {}
    for line in stdout.splitlines():
        match = SCENARIO_LINE.match(line)
        if match:
            verdicts.setdefault(match.group(1), []).append(match.group(2))
    return verdicts


def _output(proc: subprocess.CompletedProcess[str]) -> str:
    return f'stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}'


@pytest.mark.timeout(WALK_WALL_BACKSTOP_SECS)
def test_the_walk_holds_every_expected_scenario(tmp_path: Path) -> None:
    proc = _walk(WALK, tmp_path)
    assert proc.returncode == 0, _output(proc)
    assert _verdicts(proc.stdout) == {sid: ['ok'] for sid in EXPECTED}, _output(proc)
    stray = [
        line for line in proc.stdout.splitlines()
        if not SCENARIO_LINE.match(line) and not line.startswith(SUMMARY_PREFIX)
    ]
    assert stray == [], _output(proc)


def test_a_sigterm_mid_walk_leaves_no_process_in_its_group(tmp_path: Path) -> None:
    cwd, env = _walk_cwd_env(tmp_path)
    proc = subprocess.Popen(
        [sys.executable, '-I', '-S', str(WALK)], cwd=cwd, env=env, start_new_session=True,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
    )
    pgid = proc.pid
    try:
        assert proc.stdout is not None
        first = next((line for line in proc.stdout if SCENARIO_LINE.match(line)), None)
        assert first is not None, 'the walk printed no scenario line'
        os.kill(proc.pid, signal.SIGTERM)
        proc.wait(timeout=60)
        with pytest.raises(ProcessLookupError):
            os.killpg(pgid, 0)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(pgid, signal.SIGKILL)
        proc.wait()


def test_the_walk_runs_as_an_executable(tmp_path: Path) -> None:
    cwd, env = _walk_cwd_env(tmp_path)
    proc = subprocess.run([str(WALK), '--help'], cwd=cwd, env=env, capture_output=True, text=True)
    assert proc.returncode == 0, _output(proc)


def _mirror_checkout(mirror: Path) -> Path:
    """A checkout mirror whose program scripts and walk are copies, the rest linked; returns its walk."""
    shutil.copytree(PROGRAM_DIR, mirror / MIRRORED_PROGRAM_DIR, ignore=shutil.ignore_patterns('__pycache__'))
    (mirror / 'scripts').mkdir()
    walk = Path(shutil.copy2(WALK, mirror / 'scripts' / WALK.name))
    for linked in ('shared', 'orchestrator', 'skills/spawn'):
        (mirror / linked).symlink_to(REPO_ROOT / linked)
    return walk


def _plant_third_party_import(mirror: Path) -> None:
    seam_scan = mirror / MIRRORED_PROGRAM_DIR / 'seam_scan.py'
    source = seam_scan.read_text(encoding='utf-8')
    assert IMPORT_ANCHOR in source, f'{seam_scan} has no {IMPORT_ANCHOR!r} to plant after'
    seam_scan.write_text(source.replace(IMPORT_ANCHOR, IMPORT_ANCHOR + 'import httpx\n', 1), encoding='utf-8')


def _lines_of(stdout: str, scenario: str) -> list[str]:
    return [line for line in stdout.splitlines() if line.startswith(f'{scenario} ')]


@pytest.mark.timeout(WALK_WALL_BACKSTOP_SECS)
def test_a_third_party_import_fails_the_walk_at_b14(tmp_path: Path) -> None:
    walk = _mirror_checkout(tmp_path / 'mirror')
    _plant_third_party_import(tmp_path / 'mirror')

    proc = _walk(walk, tmp_path, rows=('B1', 'B2', 'B14'))

    assert proc.returncode == 1, _output(proc)
    assert _verdicts(proc.stdout) == {'B1': ['ok'], 'B2': ['FAIL'], 'B14': ['FAIL']}, _output(proc)
    # A partial walk fails B14 for the entry points it never ran too, so the verdict alone proves nothing.
    (b14,) = _lines_of(proc.stdout, 'B14')
    assert 'seam_scan.py --help exits 1' in b14 and 'httpx' in b14, _output(proc)


@pytest.mark.timeout(WALK_WALL_BACKSTOP_SECS)
def test_only_runs_the_named_rows_in_walk_order_and_counts_them(tmp_path: Path) -> None:
    proc = _walk(WALK, tmp_path, rows=('B3', 'B1'))

    assert proc.returncode == 0, _output(proc)
    assert list(_verdicts(proc.stdout).items()) == [('B1', ['ok']), ('B3', ['ok'])], _output(proc)
    assert f'{SUMMARY_PREFIX}2/2 scenarios hold' in proc.stdout, _output(proc)


@pytest.mark.timeout(WALK_WALL_BACKSTOP_SECS)
def test_only_refuses_a_row_the_walk_does_not_have(tmp_path: Path) -> None:
    proc = _walk(WALK, tmp_path, rows=('B1', 'B99'))

    assert proc.returncode == 2, _output(proc)
    assert _verdicts(proc.stdout) == {}, _output(proc)
    assert 'B99' in proc.stderr and 'unrecognized arguments' not in proc.stderr, _output(proc)


def _assert_cannot_run(proc: subprocess.CompletedProcess[str], reason: str) -> None:
    assert proc.returncode == 2, _output(proc)
    assert _verdicts(proc.stdout) == {}, _output(proc)
    assert proc.stderr.startswith('cannot run: ') and reason in proc.stderr, _output(proc)


@pytest.mark.timeout(WALK_WALL_BACKSTOP_SECS)
def test_a_scratch_root_inside_the_checkout_cannot_run(tmp_path: Path) -> None:
    mirror = tmp_path / 'mirror'
    walk = _mirror_checkout(mirror)

    proc = _walk(walk, tmp_path, scratch=mirror / 'tmp')

    _assert_cannot_run(proc, f'is inside the checkout {mirror.resolve()}')


@pytest.mark.timeout(WALK_WALL_BACKSTOP_SECS)
def test_a_malformed_fixture_program_cannot_run_but_still_helps(tmp_path: Path) -> None:
    mirror = tmp_path / 'mirror'
    walk = _mirror_checkout(mirror)
    program = mirror / MIRRORED_PROGRAM_DIR / 'fixture' / 'program.json'
    program.write_text('{', encoding='utf-8')

    proc = _walk(walk, tmp_path)

    _assert_cannot_run(proc, str(program.resolve()))
    cwd, env = _walk_cwd_env(tmp_path)
    helped = subprocess.run(
        [sys.executable, '-I', '-S', str(walk), '--help'], cwd=cwd, env=env, capture_output=True, text=True,
    )
    assert helped.returncode == 0, _output(helped)


STILL_CLOCK_READS_BEFORE_RELEASE = 10


def _stand_in_walk(tmp_path: Path, body: str) -> Path:
    stand_in = tmp_path / 'stand_in_walk.py'
    stand_in.write_text(f'import os, pathlib, signal, time\nprint(os.getpid(), flush=True)\n{body}', encoding='utf-8')
    return stand_in


def test_the_walk_bound_counts_the_walks_own_time_not_the_wall_clock(tmp_path: Path) -> None:
    """The injected clock never moves, and releases the stand-in only on its
    STILL_CLOCK_READS_BEFORE_RELEASE-th read, by which time the polls already
    outlast the budget on the wall clock."""
    go = tmp_path / 'go'
    stand_in = _stand_in_walk(
        tmp_path, f'while not pathlib.Path({str(go)!r}).exists():\n    time.sleep(0.05)\nprint("DONE")\n',
    )
    clocked_pids: list[int] = []

    def stall_clock(pid: int) -> Callable[[], float]:
        clocked_pids.append(pid)
        reads = 0

        def still_clock() -> float:
            nonlocal reads
            reads += 1
            if reads == STILL_CLOCK_READS_BEFORE_RELEASE:
                go.touch()
            return 0.0

        return still_clock

    proc = _walk(stand_in, tmp_path, own_time_budget=0.01, stall_clock=stall_clock)

    assert proc.returncode == 0, _output(proc)
    assert len(clocked_pids) == 1, clocked_pids
    assert proc.stdout == f'{clocked_pids[0]}\nDONE\n', _output(proc)


def test_a_walk_that_never_exits_is_stopped_on_its_own_time(tmp_path: Path) -> None:
    stand_in = _stand_in_walk(tmp_path, 'signal.pause()\n')

    with pytest.raises(subprocess.TimeoutExpired) as raised:
        _walk(stand_in, tmp_path, own_time_budget=1)

    assert raised.value.timeout == 1
    pid = _decode(raised.value.stdout).strip()
    assert pid.isdigit(), raised.value
    assert any(pid in note for note in raised.value.__notes__), raised.value.__notes__


def _walk_running_legs(
    module_configs: dict[str, ModuleConfig], root_config: OrchestratorConfig,
) -> dict[str, tuple[str, float | None]]:
    """Each verify leg whose test command runs this module's tree: its command and verify budget, by leg name."""
    root_budget = root_config.verify_command_timeout_secs
    legs = {prefix: (config.test_command, config.verify_command_timeout_secs) for prefix, config in module_configs.items()}
    legs['the repo-root fallback chain'] = (root_config.test_command, root_budget)
    legs['the merge gate history leg'] = (root_config.merge_gate_history_test_command, root_budget)
    return {
        leg: (command, budget) for leg, (command, budget) in legs.items()
        if command and THIS_TREE in fleet_pytest_suite_names(command)
    }


def _per_test_caps(test_command: str) -> list[int | None]:
    return [verify_cli_timeout(shlex.join(clause)) for clause, _ in shell_clauses(test_command) if vci.PYTEST in clause]


def test_the_walks_wall_backstop_outlasts_the_verify_cap_and_fits_the_legs_ceiling(
    discover_module_configs: Callable[[], dict[str, ModuleConfig]],
    root_config: OrchestratorConfig,
) -> None:
    legs = _walk_running_legs(discover_module_configs(), root_config)
    assert {THIS_TREE, 'the repo-root fallback chain'} <= legs.keys(), legs
    published = published_pairs()
    for leg, (test_command, budget) in sorted(legs.items()):
        caps = _per_test_caps(test_command)
        assert caps and all(cap is not None and cap < WALK_WALL_BACKSTOP_SECS for cap in caps), (
            f'leg {leg!r} caps each test at {caps}s of wall clock, not all below the walk tests\' backstop of '
            f'{WALK_WALL_BACKSTOP_SECS}s, so pytest-timeout\'s wall clock, not the walk\'s own-time budget, '
            'decides their verdict'
        )
        if leg in published:
            worst = published[leg].worst
            assert worst is not None, f'leg {leg!r} publishes no literal worst green run'
            needed = min_leg_budget_for_ceiling(worst, WALK_WALL_BACKSTOP_SECS)
            assert budget is not None and needed <= budget, (
                f'leg {leg!r} budgets {budget}s, below the {needed}s a hang reaching the walk tests\' backstop '
                'needs after its worst green run, so the hang would surface as an unattributed infra_timeout'
            )
    assert WALK_WALL_BACKSTOP_SECS <= WHOLE_TREE_SCAN_TEST_TIMEOUT, (
        f'the walk tests\' backstop of {WALK_WALL_BACKSTOP_SECS}s passes {WHOLE_TREE_SCAN_TEST_TIMEOUT}s, the '
        'longest per-test ceiling the legs running this module already budget for (gated by '
        'tests/scripts/test_module_verify_budgets.py::test_every_leg_outlasts_the_longest_ceiling_its_tests_carry); '
        'a longer backstop could outlast a leg\'s verify budget, so a hang would surface as an unattributed '
        'infra_timeout'
    )
